//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <utility>

#include "db/db_test_util.h"
#include "db/seqno_to_time_mapping.h"
#include "file/sst_file_manager_impl.h"
#include "port/stack_trace.h"
#include "rocksdb/experimental.h"
#include "rocksdb/io_status.h"
#include "rocksdb/sst_file_manager.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/checkpoint.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/defer.h"
#include "util/random.h"
#include "utilities/fault_injection_env.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {

class DBErrorHandlingFSTest : public DBTestBase {
 public:
  DBErrorHandlingFSTest()
      : DBTestBase("db_error_handling_fs_test", /*env_do_fsync=*/true) {
    fault_fs_ = std::make_shared<FaultInjectionTestFS>(env_->GetFileSystem());
    fault_env_.reset(new CompositeEnvWrapper(env_, fault_fs_));
  }

  ~DBErrorHandlingFSTest() override {
    // Before destroying fault_env_
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->LoadDependency({});
    SyncPoint::GetInstance()->ClearAllCallBacks();
    Close();
  }

  std::string GetManifestNameFromLiveFiles() {
    std::vector<std::string> live_files;
    uint64_t manifest_size;

    Status s = dbfull()->GetLiveFiles(live_files, &manifest_size, false);
    if (!s.ok()) {
      return "";
    }
    for (auto& file : live_files) {
      uint64_t num = 0;
      FileType type;
      if (ParseFileName(file, &num, &type) && type == kDescriptorFile) {
        return file;
      }
    }
    return "";
  }

  // Used by the tests of a sync write whose MANIFEST commit of synced WAL
  // sizes fails after the write's WAL record is written. Opens the DB with the
  // column family "pikachu" (handle 1), writes "a" to the default column
  // family and "c0" to "pikachu", and switches to a new WAL. The old WAL is
  // then inactive and not synced, so the next sync write records its synced
  // size in the MANIFEST. Then it makes that MANIFEST commit fail with
  // `error` for a sync write batch with "b1" and "b2" in the default column
  // family and "c1" in "pikachu". The error is injected after LogAndApply(),
  // so VersionSet::io_status() stays OK, as when another edit in the same
  // MANIFEST group commit fails before the MANIFEST write. Returns the status
  // of the failed write. The caller enables sync point processing before the
  // call, so that it can hold the recovery that the failure starts.
  //
  // `failed_commit` says which MANIFEST commit of the write fails. With
  // two_write_queues, a sync write commits the synced WAL sizes twice, and
  // `failed_commit` 2 fails the second commit. Otherwise it is 1. With
  // `wal_termination_point`, the batch has a WAL termination point after its
  // last entry, as a WriteCommitted transaction commit has. Then the write
  // path copies the batch before the WAL write, and the WAL record still holds
  // all three entries.
  Status OpenAndFailWalManifestCommitOfSyncWrite(
      const Options& options, const IOStatus& error, int failed_commit = 1,
      bool wal_termination_point = false) {
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    EXPECT_OK(Put(0, "a", "va"));
    EXPECT_OK(Put(1, "c0", "vc0"));
    EXPECT_OK(dbfull()->TEST_SwitchMemtable());

    std::atomic<int> commit_count{0};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::ApplyWALToManifestAfterWALWrite:AfterLogAndApply",
        [&](void* arg) {
          if (++commit_count == failed_commit) {
            *static_cast<Status*>(arg) = error;
          }
        });
    WriteBatch batch;
    EXPECT_OK(batch.Put(handles_[0], "b1", "vb1"));
    EXPECT_OK(batch.Put(handles_[0], "b2", "vb2"));
    EXPECT_OK(batch.Put(handles_[1], "c1", "vc1"));
    if (wal_termination_point) {
      batch.MarkWalTerminationPoint();
    }
    WriteOptions write_options;
    write_options.sync = true;
    Status s = db_->Write(write_options, &batch);
    SyncPoint::GetInstance()->ClearCallBack(
        "DBImpl::ApplyWALToManifestAfterWALWrite:AfterLogAndApply");
    EXPECT_EQ(commit_count.load(), failed_commit);
    return s;
  }

  // Holds automatic recovery from starting until ActivateFSAndRecover(), so
  // the first auto resume attempt does not run against the failed FS.
  void HoldAutoRecovery() {
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBErrorHandlingFSTest::ReleaseAutoRecovery",
          "RecoverFromRetryableBGIOError:BeforeStart"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess",
          "DBErrorHandlingFSTest::AutoRecoveryDone"}});
  }

  // Re-activates the FS and recovers from the background error: with a manual
  // Resume() if auto resume is disabled, otherwise by waiting for the auto
  // recovery held by HoldAutoRecovery() to succeed. The recovery thread is
  // waited on directly because OnErrorRecoveryEnd() fires before the thread
  // finishes, and a later shutdown would notify again.
  void ActivateFSAndRecover() {
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
    TEST_SYNC_POINT("DBErrorHandlingFSTest::ReleaseAutoRecovery");
    if (dbfull()->GetDBOptions().max_bgerror_resume_count > 0) {
      TEST_SYNC_POINT("DBErrorHandlingFSTest::AutoRecoveryDone");
    } else {
      ASSERT_OK(dbfull()->Resume());
    }
    ASSERT_OK(dbfull()->TEST_GetBGError());
    SyncPoint::GetInstance()->DisableProcessing();
  }

  void CheckFatalRecoveryErrorOverrideAllowsRetryAndRecovery(bool clear_to_ok);

  std::shared_ptr<FaultInjectionTestFS> fault_fs_;
  std::unique_ptr<Env> fault_env_;
};

class ErrorHandlerFSListener : public EventListener {
 public:
  ErrorHandlerFSListener()
      : mutex_(),
        cv_(&mutex_),
        no_auto_recovery_(false),
        recovery_complete_(false),
        file_creation_started_(false),
        override_bg_error_(false),
        file_count_(0),
        fault_fs_(nullptr) {}
  ~ErrorHandlerFSListener() override {
    file_creation_error_.PermitUncheckedError();
    bg_error_.PermitUncheckedError();
    new_bg_error_.PermitUncheckedError();
  }

  void OnTableFileCreationStarted(
      const TableFileCreationBriefInfo& /*ti*/) override {
    InstrumentedMutexLock l(&mutex_);
    file_creation_started_ = true;
    if (file_count_ > 0) {
      if (--file_count_ == 0) {
        fault_fs_->SetFilesystemActive(false, file_creation_error_);
        file_creation_error_ = IOStatus::OK();
      }
    }
    cv_.SignalAll();
  }

  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* auto_recovery) override {
    bg_error.PermitUncheckedError();
    if (*auto_recovery && no_auto_recovery_) {
      *auto_recovery = false;
    }
  }

  void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
    InstrumentedMutexLock l(&mutex_);
    recovery_complete_ = true;
    cv_.SignalAll();
    new_bg_error_ = info.new_bg_error;
  }

  bool WaitForRecovery(uint64_t /*abs_time_us*/) {
    InstrumentedMutexLock l(&mutex_);
    while (!recovery_complete_) {
      cv_.Wait(/*abs_time_us*/);
    }
    if (recovery_complete_) {
      recovery_complete_ = false;
      return true;
    }
    return false;
  }

  void WaitForTableFileCreationStarted(uint64_t /*abs_time_us*/) {
    InstrumentedMutexLock l(&mutex_);
    while (!file_creation_started_) {
      cv_.Wait(/*abs_time_us*/);
    }
    file_creation_started_ = false;
  }

  void OnBackgroundError(BackgroundErrorReason /*reason*/,
                         Status* bg_error) override {
    if (override_bg_error_) {
      *bg_error = bg_error_;
      override_bg_error_ = false;
    }
  }

  void EnableAutoRecovery(bool enable = true) { no_auto_recovery_ = !enable; }

  void OverrideBGError(Status bg_err) {
    bg_error_ = std::move(bg_err);
    override_bg_error_ = true;
  }

  void InjectFileCreationError(FaultInjectionTestFS* fs, int file_count,
                               IOStatus io_s) {
    fault_fs_ = fs;
    file_count_ = file_count;
    file_creation_error_ = std::move(io_s);
  }

  Status new_bg_error() { return new_bg_error_; }

 private:
  InstrumentedMutex mutex_;
  InstrumentedCondVar cv_;
  bool no_auto_recovery_;
  bool recovery_complete_;
  bool file_creation_started_;
  bool override_bg_error_;
  int file_count_;
  IOStatus file_creation_error_;
  Status bg_error_;
  Status new_bg_error_;
  FaultInjectionTestFS* fault_fs_;
};

TEST_F(DBErrorHandlingFSTest, FlushWriteError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [&](void*) {
    fault_fs_->SetFilesystemActive(false, IOStatus::NoSpace("Out of space"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  Destroy(options);
}

// All the NoSpace IOError will be handled as the regular BG Error no matter the
// retryable flag is set of not. So the auto resume for retryable IO Error will
// not be triggered. Also, it is mapped as hard error.
TEST_F(DBErrorHandlingFSTest, FlushWriteNoSpaceError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::NoSpace("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(1), "val1"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(1), "val1"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));
  Reopen(options);
  ASSERT_EQ("val1", Get(Key(1)));

  ASSERT_OK(Put(Key(2), "val2"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeSyncTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  Reopen(options);
  ASSERT_EQ("val2", Get(Key(2)));

  ASSERT_OK(Put(Key(3), "val3"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeCloseTableFile",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  Reopen(options);
  ASSERT_EQ("val3", Get(Key(3)));

  Destroy(options);
}

// Without auto resume, the error stops writes until a manual Resume(). With
// auto resume, it is a soft error cleared by automatic recovery.
TEST_F(DBErrorHandlingFSTest, FlushWriteFileScopeError) {
  for (int resume_count : {0, 2}) {
    SCOPED_TRACE("max_bgerror_resume_count=" + std::to_string(resume_count));
    std::shared_ptr<ErrorHandlerFSListener> listener =
        std::make_shared<ErrorHandlerFSListener>();
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.listeners.emplace_back(listener);
    options.max_bgerror_resume_count = resume_count;
    const Status::Severity expected_severity =
        resume_count > 0 ? Status::Severity::kSoftError
                         : Status::Severity::kHardError;

    listener->EnableAutoRecovery(false);
    DestroyAndReopen(options);

    IOStatus error_msg = IOStatus::IOError("File Scope Data Loss Error");
    error_msg.SetDataLoss(true);
    error_msg.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
    error_msg.SetRetryable(false);

    auto fail_flush_and_recover = [&](const char* sync_point,
                                      const std::string& key) {
      ASSERT_OK(Put(key, "val"));
      HoldAutoRecovery();
      SyncPoint::GetInstance()->SetCallBack(sync_point, [&](void*) {
        fault_fs_->SetFilesystemActive(false, error_msg);
      });
      SyncPoint::GetInstance()->EnableProcessing();
      ASSERT_EQ(Flush().severity(), expected_severity);
      ASSERT_NO_FATAL_FAILURE(ActivateFSAndRecover());
      Reopen(options);
      ASSERT_EQ("val", Get(key));
    };

    ASSERT_NO_FATAL_FAILURE(
        fail_flush_and_recover("BuildTable:BeforeFinishBuildTable", Key(1)));
    ASSERT_NO_FATAL_FAILURE(
        fail_flush_and_recover("BuildTable:BeforeSyncTable", Key(2)));
    ASSERT_NO_FATAL_FAILURE(
        fail_flush_and_recover("BuildTable:BeforeCloseTableFile", Key(3)));

    // not file scope, but retyrable set
    error_msg.SetDataLoss(false);
    error_msg.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFileSystem);
    error_msg.SetRetryable(true);
    ASSERT_NO_FATAL_FAILURE(
        fail_flush_and_recover("BuildTable:BeforeCloseTableFile", Key(4)));

    Destroy(options);
  }
}

// A retryable SST write error during a flush is a soft error that recovery
// fixes by retrying the flush. A writer that waits for that flush must finish
// once recovery is done.
TEST_F(DBErrorHandlingFSTest, RetryableFlushErrorWithWriterStalledOnFlush) {
  for (bool two_write_queues : {false, true}) {
    SCOPED_TRACE("two_write_queues=" + std::to_string(two_write_queues));
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.two_write_queues = two_write_queues;
    options.write_buffer_size = 64 << 10;
    options.max_write_buffer_number = 2;
    options.min_write_buffer_number_to_merge = 1;
    options.bgerror_resume_retry_interval = 100000;
    DestroyAndReopen(options);

    IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
    error_msg.SetRetryable(true);
    std::atomic<bool> injected{false};
    // The first flush fails only after the writer stops on its memtables.
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::DelayWrite:Wait", "BuildTable:BeforeFinishBuildTable"}});
    SyncPoint::GetInstance()->SetCallBack(
        "BuildTable:BeforeFinishBuildTable", [&](void*) {
          if (!injected.exchange(true)) {
            fault_fs_->SetFilesystemActive(false, error_msg);
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "RecoverFromRetryableBGIOError:BeforeStart",
        [&](void*) { fault_fs_->SetFilesystemActive(true); });
    SyncPoint::GetInstance()->EnableProcessing();

    const std::string value(40 << 10, 'v');
    for (int i = 0; i < 8; ++i) {
      ASSERT_OK(Put(Key(i), value));
    }
    ASSERT_TRUE(injected);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->LoadDependency({});
    for (int i = 0; i < 8; ++i) {
      ASSERT_EQ(value, Get(Key(i)));
    }
  }
}

// A retryable error syncing closed WALs during a flush is a hard error. A
// writer that waits for that flush gets the error, and recovery then flushes
// and resumes writes.
TEST_F(DBErrorHandlingFSTest, FlushWALSyncErrorWithWriterStalledOnFlush) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.write_buffer_size = 64 << 10;
  options.max_write_buffer_number = 2;
  options.min_write_buffer_number_to_merge = 1;
  options.bgerror_resume_retry_interval = 100000;
  // With two column families, a flush syncs the closed WALs.
  CreateAndReopenWithCF({"pikachu"}, options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);
  std::atomic<bool> injected{false};
  // The first flush fails only after the writer stops on its memtables.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::DelayWrite:Wait", "DBImpl::SyncClosedWals:Start"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "DBErrorHandlingFSTest::FlushWALSyncErrorWithWriterStalledOnFlush:"
        "Recovered"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start", [&](void*) {
        if (!injected.exchange(true)) {
          fault_fs_->SetFilesystemActive(false, error_msg);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "RecoverFromRetryableBGIOError:BeforeStart",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  SyncPoint::GetInstance()->EnableProcessing();

  const std::string value(40 << 10, 'v');
  Status s;
  int num_written = 0;
  while (num_written < 8) {
    s = Put(Key(num_written), value);
    if (!s.ok()) {
      break;
    }
    ++num_written;
  }
  ASSERT_TRUE(injected);
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  ASSERT_EQ(s.severity(), Status::Severity::kHardError);

  TEST_SYNC_POINT(
      "DBErrorHandlingFSTest::FlushWALSyncErrorWithWriterStalledOnFlush:"
      "Recovered");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->LoadDependency({});
  ASSERT_OK(Put(Key(num_written), value));
  for (int i = 0; i <= num_written; ++i) {
    ASSERT_EQ(value, Get(Key(i)));
  }
}

TEST_F(DBErrorHandlingFSTest, FlushWALWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  listener->EnableAutoRecovery(false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();

  CreateAndReopenWithCF({"pikachu, sdfsdfsdf"}, options);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = false;
  ASSERT_OK(Put(Key(1), "val1", wo));

  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  auto cfh = dbfull()->GetColumnFamilyHandle(1);
  s = dbfull()->DropColumnFamily(cfh);

  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(3), "val3", wo));
  ASSERT_EQ("val3", Get(Key(3)));
  s = Flush();
  ASSERT_OK(s);
  ASSERT_EQ("val3", Get(Key(3)));

  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushWALAtomicWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  options.atomic_flush = true;
  Status s;

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  listener->EnableAutoRecovery(false);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Start",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();

  CreateAndReopenWithCF({"pikachu, sdfsdfsdf"}, options);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = false;
  ASSERT_OK(Put(Key(1), "val1", wo));

  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  auto cfh = dbfull()->GetColumnFamilyHandle(1);
  s = dbfull()->DropColumnFamily(cfh);

  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(3), "val3", wo));
  ASSERT_EQ("val3", Get(Key(3)));
  s = Flush();
  ASSERT_OK(s);
  ASSERT_EQ("val3", Get(Key(3)));

  Destroy(options);
}

// The flush error is injected before we finish the table build
TEST_F(DBErrorHandlingFSTest, FlushWritNoWALRetryableError1) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  ASSERT_OK(Put(Key(1), "val1", wo));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  // Without auto resume, the error stops writes until a manual Resume()
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_NOK(Put(Key(2), "val2", wo));
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(2), "val2", wo));
  ASSERT_EQ("val2", Get(Key(2)));
  ASSERT_OK(Put(Key(3), "val3", wo));
  ASSERT_EQ("val3", Get(Key(3)));
  s = Flush();
  ASSERT_OK(s);
  ASSERT_EQ("val3", Get(Key(3)));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));

  Destroy(options);
}

// The retryable IO error is injected before we sync table
TEST_F(DBErrorHandlingFSTest, FlushWriteNoWALRetryableError2) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;

  ASSERT_OK(Put(Key(1), "val1", wo));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeSyncTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  // Without auto resume, the error stops writes until a manual Resume()
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_NOK(Put(Key(2), "val2", wo));
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(2), "val2", wo));
  ASSERT_EQ("val2", Get(Key(2)));
  ASSERT_OK(Put(Key(3), "val3", wo));
  ASSERT_EQ("val3", Get(Key(3)));
  s = Flush();
  ASSERT_OK(s);
  ASSERT_EQ("val3", Get(Key(3)));

  Destroy(options);
}

// The retryable IO error is injected before we close the table file
TEST_F(DBErrorHandlingFSTest, FlushWriteNoWALRetryableError3) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;

  ASSERT_OK(Put(Key(1), "val1", wo));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeCloseTableFile",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  // Without auto resume, the error stops writes until a manual Resume()
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_NOK(Put(Key(2), "val2", wo));
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(2), "val2", wo));
  ASSERT_EQ("val2", Get(Key(2)));
  ASSERT_OK(Put(Key(3), "val3", wo));
  ASSERT_EQ("val3", Get(Key(3)));
  s = Flush();
  ASSERT_OK(s);
  ASSERT_EQ("val3", Get(Key(3)));

  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, ManifestWriteError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        fault_fs_->SetFilesystemActive(false,
                                       IOStatus::NoSpace("Out of space"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

TEST_F(DBErrorHandlingFSTest, ManifestWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

// Without auto resume, the error stops writes until a manual Resume(). With
// auto resume, it is a soft error cleared by automatic recovery.
TEST_F(DBErrorHandlingFSTest, ManifestWriteFileScopeError) {
  for (int resume_count : {0, 2}) {
    SCOPED_TRACE("max_bgerror_resume_count=" + std::to_string(resume_count));
    std::shared_ptr<ErrorHandlerFSListener> listener =
        std::make_shared<ErrorHandlerFSListener>();
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.listeners.emplace_back(listener);
    options.max_bgerror_resume_count = resume_count;
    const Status::Severity expected_severity =
        resume_count > 0 ? Status::Severity::kSoftError
                         : Status::Severity::kHardError;

    listener->EnableAutoRecovery(false);
    DestroyAndReopen(options);
    const std::string old_manifest = GetManifestNameFromLiveFiles();

    IOStatus error_msg = IOStatus::IOError("File Scope Data Loss Error");
    error_msg.SetDataLoss(true);
    error_msg.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
    error_msg.SetRetryable(false);

    ASSERT_OK(Put(Key(0), "val"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put(Key(1), "val"));
    HoldAutoRecovery();
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WriteManifest",
        [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
    SyncPoint::GetInstance()->EnableProcessing();
    Status s = Flush();
    ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
    ASSERT_EQ(s.severity(), expected_severity);
    ASSERT_NO_FATAL_FAILURE(ActivateFSAndRecover());

    ASSERT_NE(GetManifestNameFromLiveFiles(), old_manifest);
    ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

    Reopen(options);
    ASSERT_EQ("val", Get(Key(0)));
    ASSERT_EQ("val", Get(Key(1)));
    Close();
  }
}

TEST_F(DBErrorHandlingFSTest, ManifestWriteNoWALRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  ASSERT_OK(Put(Key(0), "val", wo));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val", wo));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

TEST_F(DBErrorHandlingFSTest, DoubleManifestWriteError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        fault_fs_->SetFilesystemActive(false,
                                       IOStatus::NoSpace("Out of space"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_TRUE(s.IsNoSpace());
  ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
            ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  fault_fs_->SetFilesystemActive(true);

  // This Resume() will attempt to create a new manifest file and fail again
  s = dbfull()->Resume();
  ASSERT_TRUE(s.IsNoSpace());
  ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
            ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  fault_fs_->SetFilesystemActive(true);
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  // A successful Resume() will create a new manifest file
  s = dbfull()->Resume();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

TEST_F(DBErrorHandlingFSTest, CompactionManifestWriteError) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  Status s;
  std::string old_manifest;
  std::string new_manifest;
  std::atomic<bool> fail_manifest(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Put(Key(2), "val"));
  s = Flush();
  ASSERT_OK(s);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      // Wait for flush of 2nd L0 file before starting compaction
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"},
       // Wait for compaction to detect manifest write error
       {"BackgroundCallCompaction:1", "CompactionManifestWriteError:0"},
       // Make compaction thread wait for error to be cleared
       {"CompactionManifestWriteError:1",
        "DBImpl::BackgroundCallCompaction:FoundObsoleteFiles"},
       // Wait for DB instance to clear bg_error before calling
       // TEST_WaitForCompact
       {"SstFileManagerImpl::ErrorCleared", "CompactionManifestWriteError:2"}});
  // trigger manifest write failure in compaction thread
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) { fail_manifest.store(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (fail_manifest.load()) {
          fault_fs_->SetFilesystemActive(false,
                                         IOStatus::NoSpace("Out of space"));
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  // This Flush will trigger a compaction, which will fail when appending to
  // the manifest
  s = Flush();
  ASSERT_OK(s);

  TEST_SYNC_POINT("CompactionManifestWriteError:0");
  // Clear all errors so when the compaction is retried, it will succeed
  fault_fs_->SetFilesystemActive(true);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  TEST_SYNC_POINT("CompactionManifestWriteError:1");
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  TEST_SYNC_POINT("CompactionManifestWriteError:2");

  s = dbfull()->TEST_WaitForCompact();
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());
  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  ASSERT_EQ("val", Get(Key(2)));
  Close();
}

TEST_F(DBErrorHandlingFSTest, CompactionManifestWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  Status s;
  std::string old_manifest;
  std::string new_manifest;
  std::atomic<bool> fail_manifest(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Put(Key(2), "val"));
  s = Flush();
  ASSERT_OK(s);

  listener->OverrideBGError(Status(error_msg, Status::Severity::kHardError));
  listener->EnableAutoRecovery(false);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      // Wait for flush of 2nd L0 file before starting compaction
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"},
       // Wait for compaction to detect manifest write error
       {"BackgroundCallCompaction:1", "CompactionManifestWriteError:0"},
       // Make compaction thread wait for error to be cleared
       {"CompactionManifestWriteError:1",
        "DBImpl::BackgroundCallCompaction:FoundObsoleteFiles"}});
  // trigger manifest write failure in compaction thread
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) { fail_manifest.store(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (fail_manifest.load()) {
          fault_fs_->SetFilesystemActive(false, error_msg);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  TEST_SYNC_POINT("CompactionManifestWriteError:0");
  ASSERT_FALSE(dbfull()->TEST_GetFilesToQuarantine().empty());
  TEST_SYNC_POINT("CompactionManifestWriteError:1");

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);

  fault_fs_->SetFilesystemActive(true);
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  s = dbfull()->Resume();
  ASSERT_OK(s);

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);
  ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  ASSERT_EQ("val", Get(Key(2)));
  Close();
}

TEST_F(DBErrorHandlingFSTest, CompactionWriteError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  Status s;
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "va;"));
  ASSERT_OK(Put(Key(2), "va;"));
  s = Flush();
  ASSERT_OK(s);

  listener->OverrideBGError(
      Status(Status::NoSpace(), Status::Severity::kHardError));
  listener->EnableAutoRecovery(false);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) {
        fault_fs_->SetFilesystemActive(false,
                                       IOStatus::NoSpace("Out of space"));
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);

  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_OK(s);
  Destroy(options);
}

// Without auto resume, a retryable or file scope IO error during compaction
// must stop writes until a manual Resume(), rather than being silently
// retried by rescheduling the compaction.
TEST_F(DBErrorHandlingFSTest, CompactionWriteErrorNoAutoResume) {
  IOStatus retryable_error = IOStatus::IOError("Retryable IO Error");
  retryable_error.SetRetryable(true);
  IOStatus file_scope_error = IOStatus::IOError("File Scope Data Loss Error");
  file_scope_error.SetDataLoss(true);
  file_scope_error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
  file_scope_error.SetRetryable(false);

  for (const IOStatus& error_msg : {retryable_error, file_scope_error}) {
    SCOPED_TRACE(error_msg.ToString());
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.level0_file_num_compaction_trigger = 2;
    options.max_bgerror_resume_count = 0;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);

    ASSERT_OK(Put(Key(0), "val"));
    ASSERT_OK(Put(Key(2), "val"));
    ASSERT_OK(Flush());

    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::FlushMemTable:FlushMemTableFinished",
          "BackgroundCallCompaction:0"}});
    // Fail only the first attempt, so a rescheduled compaction would succeed
    std::atomic<bool> injected(false);
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::BackgroundCompaction:Start", [&](void*) {
          if (injected.load()) {
            fault_fs_->SetFilesystemActive(true);
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "CompactionJob::OpenCompactionOutputFile", [&](void*) {
          if (!injected.exchange(true)) {
            fault_fs_->SetFilesystemActive(false, error_msg);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_OK(Put(Key(1), "val"));
    ASSERT_OK(Flush());

    Status s = dbfull()->TEST_WaitForCompact();
    ASSERT_EQ(s.severity(), Status::Severity::kHardError);
    ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
              Status::Severity::kHardError);
    ASSERT_NOK(Put(Key(3), "val"));

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
    // Reads are still served while writes are stopped
    ASSERT_EQ("val", Get(Key(1)));
    ASSERT_OK(dbfull()->Resume());
    ASSERT_OK(Put(Key(3), "val"));
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_EQ(0, NumTableFilesAtLevel(0));
    ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                     ERROR_HANDLER_AUTORESUME_COUNT));

    Reopen(options);
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ("val", Get(Key(i)));
    }
    Destroy(options);
  }
}

TEST_F(DBErrorHandlingFSTest, CorruptionError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  Status s;
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "va;"));
  ASSERT_OK(Put(Key(2), "va;"));
  s = Flush();
  ASSERT_OK(s);

  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) {
        fault_fs_->SetFilesystemActive(false,
                                       IOStatus::Corruption("Corruption"));
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_EQ(s.severity(),
            ROCKSDB_NAMESPACE::Status::Severity::kUnrecoverableError);

  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_NOK(s);
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, AutoRecoverFlushError) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery();
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [&](void*) {
    fault_fs_->SetFilesystemActive(false, IOStatus::NoSpace("Out of space"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);

  s = Put(Key(1), "val");
  ASSERT_OK(s);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_EQ(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));
  ASSERT_OK(dbfull()->SyncWAL());

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FailRecoverFlushError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  Status s;

  listener->EnableAutoRecovery();
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [&](void*) {
    fault_fs_->SetFilesystemActive(false, IOStatus::NoSpace("Out of space"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  // We should be able to shutdown the database while auto recovery is going
  // on in the background
  Close();
  DestroyDB(dbname_, options).PermitUncheckedError();
}

TEST_F(DBErrorHandlingFSTest, WALWriteError) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  Status s;
  Random rnd(301);

  listener->EnableAutoRecovery();
  DestroyAndReopen(options);

  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  {
    WriteBatch batch;
    int write_error = 0;

    for (auto i = 100; i < 199; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false,
                                           IOStatus::NoSpace("Out of space"));
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    s = dbfull()->Write(wopts, &batch);
    ASSERT_EQ(s, s.NoSpace());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  // `ClearAllCallBacks()` is needed in addition to `DisableProcessing()` to
  // drain all callbacks. Otherwise, a pending callback in the background
  // could re-disable `fault_fs_` after we enable it below.
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  for (auto i = 0; i < 199; ++i) {
    if (i < 100) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }
  Reopen(options);
  for (auto i = 0; i < 199; ++i) {
    if (i < 100) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }
  Close();
}

TEST_F(DBErrorHandlingFSTest, WALWriteRetryableError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 0;
  Random rnd(301);

  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  // For the first batch, write is successful, require sync
  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  // For the second batch, the first 2 file Append are successful, then the
  // following Append fails due to file system retryable IOError.
  {
    WriteBatch batch;
    int write_error = 0;

    for (auto i = 100; i < 200; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false, error_msg);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    Status s = dbfull()->Write(wopts, &batch);
    ASSERT_TRUE(s.IsIOError());
  }
  fault_fs_->SetFilesystemActive(true);
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  // Data in corrupted WAL are not stored
  for (auto i = 0; i < 199; ++i) {
    if (i < 100) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }

  // Resume and write a new batch, should be in the WAL
  ASSERT_OK(dbfull()->Resume());
  {
    WriteBatch batch;

    for (auto i = 200; i < 300; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  Reopen(options);
  for (auto i = 0; i < 300; ++i) {
    if (i < 100 || i >= 200) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }
  Close();
}

TEST_F(DBErrorHandlingFSTest, MultiCFWALWriteError) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  Random rnd(301);

  listener->EnableAutoRecovery();
  CreateAndReopenWithCF({"one", "two", "three"}, options);

  {
    WriteBatch batch;

    for (auto i = 1; i < 4; ++i) {
      for (auto j = 0; j < 100; ++j) {
        ASSERT_OK(batch.Put(handles_[i], Key(j), rnd.RandomString(1024)));
      }
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  {
    WriteBatch batch;
    int write_error = 0;

    // Write to one CF
    for (auto i = 100; i < 199; ++i) {
      ASSERT_OK(batch.Put(handles_[2], Key(i), rnd.RandomString(1024)));
    }

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false,
                                           IOStatus::NoSpace("Out of space"));
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    Status s = dbfull()->Write(wopts, &batch);
    ASSERT_TRUE(s.IsNoSpace());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  // `ClearAllCallBacks()` is needed in addition to `DisableProcessing()` to
  // drain all callbacks. Otherwise, a pending callback in the background
  // could re-disable `fault_fs_` after we enable it below.
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);

  for (auto i = 1; i < 4; ++i) {
    // Every CF should have been flushed
    ASSERT_EQ(NumTableFilesAtLevel(0, i), 1);
  }

  for (auto i = 1; i < 4; ++i) {
    for (auto j = 0; j < 199; ++j) {
      if (j < 100) {
        ASSERT_NE(Get(i, Key(j)), "NOT_FOUND");
      } else {
        ASSERT_EQ(Get(i, Key(j)), "NOT_FOUND");
      }
    }
  }
  ReopenWithColumnFamilies({"default", "one", "two", "three"}, options);
  for (auto i = 1; i < 4; ++i) {
    for (auto j = 0; j < 199; ++j) {
      if (j < 100) {
        ASSERT_NE(Get(i, Key(j)), "NOT_FOUND");
      } else {
        ASSERT_EQ(Get(i, Key(j)), "NOT_FOUND");
      }
    }
  }
  Close();
}

TEST_F(DBErrorHandlingFSTest, NonFileScopedWALSyncErrorRecoveryIsAtomic) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }

  const std::vector<std::string> column_family_names = {
      kDefaultColumnFamilyName, "one", "two", "three"};
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.atomic_flush = false;
  options.avoid_flush_during_shutdown = true;
  options.disable_auto_compactions = true;
  options.max_bgerror_resume_count = 0;

  for (const bool fail_recovery_flush : {false, true}) {
    SCOPED_TRACE("fail_recovery_flush=" + std::to_string(fail_recovery_flush));
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"one", "two", "three"}, options);

    // Leave the last CF empty. Recovery must still advance its WAL replay
    // boundary in the same MANIFEST commit as the non-empty CFs.
    for (size_t i = 0; i + 1 < handles_.size(); ++i) {
      ASSERT_OK(Put(static_cast<int>(i), "seed", "value"));
    }

    WriteBatch batch;
    for (ColumnFamilyHandle* handle : handles_) {
      ASSERT_OK(batch.Put(handle, "batch_key", "batch_value"));
    }

    IOStatus wal_sync_error =
        IOStatus::IOError("injected non-file-scoped WAL sync error");
    wal_sync_error.SetRetryable(true);
    std::atomic<bool> inject_wal_sync_error{true};
    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::SyncInternal:0", [&](void*) {
          if (inject_wal_sync_error.exchange(false)) {
            fault_fs_->SetFilesystemActive(false, wal_sync_error);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    WriteOptions write_options;
    write_options.sync = true;
    Status write_status = db_->Write(write_options, &batch);
    ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
    ASSERT_FALSE(inject_wal_sync_error.load());

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);

    for (size_t i = 0; i < handles_.size(); ++i) {
      ASSERT_EQ("NOT_FOUND", Get(static_cast<int>(i), "batch_key"));
    }

    std::atomic<int> flush_count{0};
    SyncPoint::GetInstance()->SetCallBack(
        "FlushJob::WriteLevel0Table:s", [&](void* status_ptr) {
          if (flush_count.fetch_add(1) == 2 && fail_recovery_flush) {
            IOStatus flush_error =
                IOStatus::IOError("injected recovery flush error");
            flush_error.SetRetryable(true);
            *static_cast<Status*>(status_ptr) = flush_error;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();

    Status resume_status = db_->Resume();
    if (fail_recovery_flush) {
      ASSERT_TRUE(resume_status.IsIOError()) << resume_status.ToString();
    } else {
      ASSERT_OK(resume_status);
    }
    ASSERT_GE(flush_count.load(), 3);

    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();

    ReopenWithColumnFamilies(column_family_names, options);
    const std::string expected =
        fail_recovery_flush ? "batch_value" : "NOT_FOUND";
    for (size_t i = 0; i < handles_.size(); ++i) {
      EXPECT_EQ(expected, Get(static_cast<int>(i), "batch_key"))
          << column_family_names[i];
    }
  }
}

TEST_F(DBErrorHandlingFSTest, MultiDBCompactionError) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  FaultInjectionTestEnv* def_env = new FaultInjectionTestEnv(env_);
  std::vector<std::unique_ptr<Env>> fault_envs;
  std::vector<FaultInjectionTestFS*> fault_fs;
  std::vector<Options> options;
  std::vector<std::shared_ptr<ErrorHandlerFSListener>> listener;
  std::vector<std::unique_ptr<DB>> db;
  std::shared_ptr<SstFileManager> sfm(NewSstFileManager(def_env));
  int kNumDbInstances = 3;
  Random rnd(301);

  for (auto i = 0; i < kNumDbInstances; ++i) {
    listener.emplace_back(new ErrorHandlerFSListener());
    options.emplace_back(GetDefaultOptions());
    fault_fs.emplace_back(new FaultInjectionTestFS(env_->GetFileSystem()));
    std::shared_ptr<FileSystem> fs(fault_fs.back());
    fault_envs.emplace_back(new CompositeEnvWrapper(def_env, fs));
    options[i].env = fault_envs.back().get();
    options[i].create_if_missing = true;
    options[i].level0_file_num_compaction_trigger = 2;
    options[i].writable_file_max_buffer_size = 32768;
    options[i].listeners.emplace_back(listener[i]);
    options[i].sst_file_manager = sfm;
    char buf[16];

    listener[i]->EnableAutoRecovery();
    // Setup for returning error for the 3rd SST, which would be level 1
    listener[i]->InjectFileCreationError(fault_fs[i], 3,
                                         IOStatus::NoSpace("Out of space"));
    snprintf(buf, sizeof(buf), "_%d", i);
    ASSERT_OK(DestroyDB(dbname_ + std::string(buf), options[i]));
    ASSERT_OK(
        DB::Open(options[i], dbname_ + std::string(buf), &db.emplace_back()));
  }

  for (auto i = 0; i < kNumDbInstances; ++i) {
    WriteBatch batch;

    for (auto j = 0; j <= 100; ++j) {
      ASSERT_OK(batch.Put(Key(j), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(db[i]->Write(wopts, &batch));
    ASSERT_OK(db[i]->Flush(FlushOptions()));
  }

  def_env->SetFilesystemActive(false, Status::NoSpace("Out of space"));
  for (auto i = 0; i < kNumDbInstances; ++i) {
    WriteBatch batch;

    // Write to one CF
    for (auto j = 100; j < 199; ++j) {
      ASSERT_OK(batch.Put(Key(j), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(db[i]->Write(wopts, &batch));
    ASSERT_OK(db[i]->Flush(FlushOptions()));
  }

  for (auto i = 0; i < kNumDbInstances; ++i) {
    Status s = static_cast<DBImpl*>(db[i].get())->TEST_WaitForCompact();
    ASSERT_EQ(s.severity(), Status::Severity::kSoftError);
    fault_fs[i]->SetFilesystemActive(true);
  }

  def_env->SetFilesystemActive(true);
  for (auto i = 0; i < kNumDbInstances; ++i) {
    std::string prop;
    ASSERT_EQ(listener[i]->WaitForRecovery(5000000), true);
    ASSERT_OK(static_cast<DBImpl*>(db[i].get())->TEST_WaitForCompact());
    EXPECT_TRUE(db[i]->GetProperty(
        "rocksdb.num-files-at-level" + std::to_string(0), &prop));
    EXPECT_EQ(atoi(prop.c_str()), 0);
    EXPECT_TRUE(db[i]->GetProperty(
        "rocksdb.num-files-at-level" + std::to_string(1), &prop));
    EXPECT_EQ(atoi(prop.c_str()), 1);
  }

  SstFileManagerImpl* sfmImpl =
      static_cast_with_check<SstFileManagerImpl>(sfm.get());
  sfmImpl->Close();

  for (auto i = 0; i < kNumDbInstances; ++i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "_%d", i);
    db[i].reset();
    fault_fs[i]->SetFilesystemActive(true);
    if (getenv("KEEP_DB")) {  // NOLINT(concurrency-mt-unsafe)
      printf("DB is still at %s%s\n", dbname_.c_str(), buf);
    } else {
      ASSERT_OK(DestroyDB(dbname_ + std::string(buf), options[i]));
    }
  }
  options.clear();
  sfm.reset();
  delete def_env;
}

TEST_F(DBErrorHandlingFSTest, MultiDBVariousErrors) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  FaultInjectionTestEnv* def_env = new FaultInjectionTestEnv(env_);
  std::vector<std::unique_ptr<Env>> fault_envs;
  std::vector<FaultInjectionTestFS*> fault_fs;
  std::vector<Options> options;
  std::vector<std::shared_ptr<ErrorHandlerFSListener>> listener;
  std::vector<std::unique_ptr<DB>> db;
  std::shared_ptr<SstFileManager> sfm(NewSstFileManager(def_env));
  int kNumDbInstances = 3;
  Random rnd(301);

  for (auto i = 0; i < kNumDbInstances; ++i) {
    listener.emplace_back(new ErrorHandlerFSListener());
    options.emplace_back(GetDefaultOptions());
    fault_fs.emplace_back(new FaultInjectionTestFS(env_->GetFileSystem()));
    std::shared_ptr<FileSystem> fs(fault_fs.back());
    fault_envs.emplace_back(new CompositeEnvWrapper(def_env, fs));
    options[i].env = fault_envs.back().get();
    options[i].create_if_missing = true;
    options[i].level0_file_num_compaction_trigger = 2;
    options[i].writable_file_max_buffer_size = 32768;
    options[i].listeners.emplace_back(listener[i]);
    options[i].sst_file_manager = sfm;
    char buf[16];

    listener[i]->EnableAutoRecovery();
    switch (i) {
      case 0:
        // Setup for returning error for the 3rd SST, which would be level 1
        listener[i]->InjectFileCreationError(fault_fs[i], 3,
                                             IOStatus::NoSpace("Out of space"));
        break;
      case 1:
        // Setup for returning error after the 1st SST, which would result
        // in a hard error
        listener[i]->InjectFileCreationError(fault_fs[i], 2,
                                             IOStatus::NoSpace("Out of space"));
        break;
      default:
        break;
    }
    snprintf(buf, sizeof(buf), "_%d", i);
    ASSERT_OK(DestroyDB(dbname_ + std::string(buf), options[i]));
    ASSERT_OK(
        DB::Open(options[i], dbname_ + std::string(buf), &db.emplace_back()));
  }

  for (auto i = 0; i < kNumDbInstances; ++i) {
    WriteBatch batch;

    for (auto j = 0; j <= 100; ++j) {
      ASSERT_OK(batch.Put(Key(j), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(db[i]->Write(wopts, &batch));
    ASSERT_OK(db[i]->Flush(FlushOptions()));
  }

  def_env->SetFilesystemActive(false, Status::NoSpace("Out of space"));
  for (auto i = 0; i < kNumDbInstances; ++i) {
    WriteBatch batch;

    // Write to one CF
    for (auto j = 100; j < 199; ++j) {
      ASSERT_OK(batch.Put(Key(j), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(db[i]->Write(wopts, &batch));
    if (i != 1) {
      ASSERT_OK(db[i]->Flush(FlushOptions()));
    } else {
      ASSERT_TRUE(db[i]->Flush(FlushOptions()).IsNoSpace());
    }
  }

  for (auto i = 0; i < kNumDbInstances; ++i) {
    Status s = static_cast<DBImpl*>(db[i].get())->TEST_WaitForCompact();
    switch (i) {
      case 0:
        ASSERT_EQ(s.severity(), Status::Severity::kSoftError);
        break;
      case 1:
        ASSERT_EQ(s.severity(), Status::Severity::kHardError);
        break;
      case 2:
        ASSERT_OK(s);
        break;
    }
    fault_fs[i]->SetFilesystemActive(true);
  }

  def_env->SetFilesystemActive(true);
  for (auto i = 0; i < kNumDbInstances; ++i) {
    std::string prop;
    if (i < 2) {
      ASSERT_EQ(listener[i]->WaitForRecovery(5000000), true);
    }
    if (i == 1) {
      ASSERT_OK(static_cast<DBImpl*>(db[i].get())->TEST_WaitForCompact());
    }
    EXPECT_TRUE(db[i]->GetProperty(
        "rocksdb.num-files-at-level" + std::to_string(0), &prop));
    EXPECT_EQ(atoi(prop.c_str()), 0);
    EXPECT_TRUE(db[i]->GetProperty(
        "rocksdb.num-files-at-level" + std::to_string(1), &prop));
    EXPECT_EQ(atoi(prop.c_str()), 1);
  }

  SstFileManagerImpl* sfmImpl =
      static_cast_with_check<SstFileManagerImpl>(sfm.get());
  sfmImpl->Close();

  for (auto i = 0; i < kNumDbInstances; ++i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "_%d", i);
    fault_fs[i]->SetFilesystemActive(true);
    db[i].reset();
    if (getenv("KEEP_DB")) {  // NOLINT(concurrency-mt-unsafe)
      printf("DB is still at %s%s\n", dbname_.c_str(), buf);
    } else {
      EXPECT_OK(DestroyDB(dbname_ + std::string(buf), options[i]));
    }
  }
  options.clear();
  delete def_env;
}

// When Put the KV-pair, the write option is set to disable WAL.
// If retryable error happens in this condition, map the bg error
// to soft error and trigger auto resume. During auto resume, SwitchMemtable
// is disabled to avoid small SST tables. Write can still be applied before
// the bg error is cleaned unless the memtable is full.
TEST_F(DBErrorHandlingFSTest, FlushWritNoWALRetryableErrorAutoRecover1) {
  // Activate the FS before the first resume
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  ASSERT_OK(Put(Key(1), "val1", wo));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:LoopOut",
        "FlushWritNoWALRetryableeErrorAutoRecover1:1"}});
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });

  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  TEST_SYNC_POINT("FlushWritNoWALRetryableeErrorAutoRecover1:1");
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ("val1", Get(Key(1)));
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(3, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(3, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(3, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));
  HistogramData autoresume_retry;
  options.statistics->histogramData(ERROR_HANDLER_AUTORESUME_RETRY_COUNT,
                                    &autoresume_retry);
  ASSERT_GE(autoresume_retry.max, 0);
  ASSERT_OK(Put(Key(2), "val2", wo));
  s = Flush();
  // Since auto resume fails, the bg error is not cleand, flush will
  // return the bg_error set before.
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  ASSERT_EQ("val2", Get(Key(2)));

  // call auto resume
  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(Put(Key(3), "val3", wo));
  // After resume is successful, the flush should be ok.
  ASSERT_OK(Flush());
  ASSERT_EQ("val3", Get(Key(3)));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, MultipleRecoveryThreads) {
  // This test creates a scenario where second write's recovery can get started
  // while mutex is released for a short period during
  // NotifyOnErrorRecoveryEnd() from the first write's recovery. This is to make
  // sure RecoverFromRetryableBGIOError() from the second write's recovery
  // thread does not start with recovery_in_prog_ = false;

  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 100;
  options.bgerror_resume_retry_interval = 1000000;  // 1 second
  options.statistics = CreateDBStatistics();

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  fault_fs_->SetFilesystemActive(false, error_msg);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"NotifyOnErrorRecoveryEnd:MutexUnlocked:1",
        "MultipleRecoveryThreads:1"},
       {"MultipleRecoveryThreads:2",
        "NotifyOnErrorRecoveryEnd:MutexUnlocked:2"},
       {"StartRecoverFromRetryableBGIOError:BeforeWaitingForOtherThread",
        "MultipleRecoveryThreads:3"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "MultipleRecoveryThreads:4"},
       {"MultipleRecoveryThreads:4",
        "StartRecoverFromRetryableBGIOError:AfterWaitingForOtherThread"}});
  SyncPoint::GetInstance()->EnableProcessing();

  // First write with read fault injected and recovery will start
  {
    ASSERT_OK(Put(Key(1), "val1", wo));
    Status s = Flush();
    ASSERT_NOK(s);
  }
  // Remove read fault injection so that first recovery can go through
  fault_fs_->SetFilesystemActive(true);

  // At this point, first recovery is now at NotifyOnErrorRecoveryEnd. Mutex is
  // released.
  TEST_SYNC_POINT("MultipleRecoveryThreads:1");

  ROCKSDB_NAMESPACE::port::Thread second_write([&] {
    // Second write with read fault injected
    fault_fs_->SetFilesystemActive(false, error_msg);
    ASSERT_OK(Put(Key(2), "val2", wo));
    Status s = Flush();
    ASSERT_NOK(s);
  });
  // Second bg thread before waiting for the first thread's recovery thread
  TEST_SYNC_POINT("MultipleRecoveryThreads:3");
  // First thread's recovery thread continues
  TEST_SYNC_POINT("MultipleRecoveryThreads:2");
  // Wait for the first thread's recovery to finish
  // (this sets recovery_in_prog_ = false)
  // And second thread continues and starts recovery thread
  TEST_SYNC_POINT("MultipleRecoveryThreads:4");
  second_write.join();
  // Remove error injection so that second thread recovery can go through
  fault_fs_->SetFilesystemActive(true);

  // Set up sync point so that we can wait for the recovery thread to finish
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:RecoverSuccess",
        "MultipleRecoveryThreads:6"}});

  // Wait for the second thread's recovery to be done
  TEST_SYNC_POINT("MultipleRecoveryThreads:6");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushWritNoWALRetryableErrorAutoRecover2) {
  // Activate the FS before the first resume
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  ASSERT_OK(Put(Key(1), "val1", wo));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });

  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_SUCCESS_COUNT));
  HistogramData autoresume_retry;
  options.statistics->histogramData(ERROR_HANDLER_AUTORESUME_RETRY_COUNT,
                                    &autoresume_retry);
  ASSERT_GE(autoresume_retry.max, 0);
  ASSERT_OK(Put(Key(2), "val2", wo));
  s = Flush();
  // Since auto resume is successful, the bg error is cleaned, flush will
  // be successful.
  ASSERT_OK(s);
  ASSERT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, AutoRecoveryEscalationSwitchesWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.track_and_verify_wals_in_manifest = true;
  options.max_bgerror_resume_count = 3;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);

  struct ErrorInjectionState {
    std::atomic<bool> fail_flush{true};
    std::atomic<bool> fail_manifest{false};
    std::atomic<bool> manifest_error_injected{false};
    std::atomic<bool> recovery_notified{false};
    std::promise<void> recovery_finished;
  };
  auto state = std::make_shared<ErrorInjectionState>();
  auto recovery_finished = state->recovery_finished.get_future();
  // Keep the failed flush counted as background work while the first recovery
  // attempt waits without the DB mutex. This lets the foreground write safely
  // escalate the retained recovery context.
  SyncPoint::GetInstance()->LoadDependency(
      {{"AutoRecoveryEscalationSwitchesWAL:ReleaseFailedFlush",
        "DBImpl::BackgroundCallFlush:FilesFound"},
       {"RecoverFromRetryableBGIOError:BeforeResume0",
        "AutoRecoveryEscalationSwitchesWAL:RecoveryStarted"}});
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::Run:PostBuildTable", [state](void* arg) {
        if (state->fail_flush.exchange(false)) {
          IOStatus error = IOStatus::IOError("injected retryable flush error");
          error.SetRetryable(true);
          *static_cast<Status*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest",
      [state](void* arg) {
        if (state->fail_manifest.exchange(false)) {
          IOStatus error =
              IOStatus::IOError("injected retryable MANIFEST error");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
          state->manifest_error_injected.store(true);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "RecoverFromRetryableBGIOError:RecoverSuccess", [state](void*) {
        if (!state->recovery_notified.exchange(true)) {
          state->recovery_finished.set_value();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(0), "value"));
  const uint64_t initial_wal = dbfull()->TEST_GetCurrentLogNumber();
  Status flush_status = Flush();
  ASSERT_EQ(Status::Severity::kSoftError, flush_status.severity());
  ASSERT_FALSE(state->fail_flush.load());
  const uint64_t failed_write_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(failed_write_wal, initial_wal);
  TEST_SYNC_POINT("AutoRecoveryEscalationSwitchesWAL:RecoveryStarted");

  const SequenceNumber sequence_before_delete = db_->GetLatestSequenceNumber();

  state->fail_manifest.store(true);
  WriteOptions write_options;
  write_options.sync = true;
  Status delete_status = db_->Delete(write_options, Key(0));
  ASSERT_TRUE(delete_status.IsIOError()) << delete_status.ToString();
  ASSERT_TRUE(state->manifest_error_injected.load());
  // The failed write used up its sequence number, because its record is in
  // the WAL.
  ASSERT_EQ(sequence_before_delete + 1, db_->GetLatestSequenceNumber());
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  TEST_SYNC_POINT("AutoRecoveryEscalationSwitchesWAL:ReleaseFailedFlush");
  ASSERT_EQ(std::future_status::ready,
            recovery_finished.wait_for(std::chrono::seconds(10)))
      << "automatic recovery did not finish";

  const uint64_t wal_after_recovery = dbfull()->TEST_GetCurrentLogNumber();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(wal_after_recovery, failed_write_wal)
      << "hard MANIFEST recovery must switch away from the WAL containing the "
         "failed synced write";

  ASSERT_OK(db_->Delete(write_options, Key(0)));
  ASSERT_EQ("NOT_FOUND", Get(Key(0)));
  Reopen(options);
  ASSERT_EQ("NOT_FOUND", Get(Key(0)));
  Destroy(options);
}

// An event that one thread sets and other threads wait for. Each wait ends
// after kTimeoutMicros, so a broken test fails instead of hanging. The timeout
// is long because CI machines can stall, and a passing test does not wait for
// it. The helpers use port::Mutex and port::CondVar, because some TSAN
// builds do not intercept the wait that std::condition_variable uses with a
// timeout, and then report false races.
class TestEvent {
 public:
  static constexpr uint64_t kTimeoutMicros = 5 * 60 * 1000000;

  TestEvent() : cv_(&mutex_) {}

  void Set() {
    MutexLock lock(&mutex_);
    set_ = true;
    cv_.SignalAll();
  }

  // Returns false if the event was not set before the timeout.
  bool Wait() {
    const uint64_t deadline =
        SystemClock::Default()->NowMicros() + kTimeoutMicros;
    MutexLock lock(&mutex_);
    while (!set_) {
      if (cv_.TimedWait(deadline)) {
        return set_;
      }
    }
    return true;
  }

 private:
  port::Mutex mutex_;
  port::CondVar cv_;
  bool set_ = false;
};

// Lets a test stop a background thread at a chosen point and check the DB
// while that thread waits. The background thread calls Hold(). The test calls
// WaitUntilHeld(), checks the DB, and then calls Release(). Each wait ends
// after TestEvent::kTimeoutMicros.
class ThreadHold {
 public:
  void Hold() {
    held_.Set();
    released_.Wait();
  }

  // Returns false if no thread called Hold() before the timeout.
  bool WaitUntilHeld() { return held_.Wait(); }

  void Release() { released_.Set(); }

 private:
  TestEvent held_;
  TestEvent released_;
};

// A listener for the quarantine tests.
// - After HoldNextBackgroundError(), the next OnBackgroundError() call waits
//   in bg_error_hold. RocksDB calls OnBackgroundError() without the DB mutex.
//   A failed flush calls it after its files are quarantined and before its
//   purge of obsolete files. So the test can run DB calls while that flush
//   waits, and it decides when the purge runs.
// - With disable_auto_recovery set, it turns off automatic recovery, for
//   example the SstFileManager recovery from a NoSpace error.
// - WaitForRecovery() waits until an error recovery ends with no error.
//   WaitForRecoveryEnd() waits until an error recovery ends with any result.
class QuarantineTestListener : public EventListener {
 public:
  QuarantineTestListener() : cv_(&mutex_) {}

  void HoldNextBackgroundError() { hold_next_bg_error_.store(true); }

  void OnBackgroundError(BackgroundErrorReason /*reason*/,
                         Status* /*bg_error*/) override {
    if (hold_next_bg_error_.exchange(false)) {
      bg_error_hold.Hold();
    }
  }

  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* auto_recovery) override {
    bg_error.PermitUncheckedError();
    if (disable_auto_recovery.load()) {
      *auto_recovery = false;
    }
  }

  void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
    MutexLock lock(&mutex_);
    ended_ = true;
    end_error_ = info.new_bg_error.ToString();
    if (info.new_bg_error.ok()) {
      recovered_ = true;
    }
    cv_.SignalAll();
  }

  // Returns false if no recovery ended before the timeout. Otherwise sets
  // *new_bg_error to the text of the background error at the end of that
  // recovery ("OK" when the recovery succeeded).
  bool WaitForRecoveryEnd(std::string* new_bg_error) {
    MutexLock lock(&mutex_);
    if (!WaitLocked(&ended_)) {
      return false;
    }
    *new_bg_error = end_error_;
    return true;
  }

  // Returns false if no recovery ended with no error before the timeout.
  bool WaitForRecovery() {
    MutexLock lock(&mutex_);
    return WaitLocked(&recovered_);
  }

  bool Recovered() {
    MutexLock lock(&mutex_);
    return recovered_;
  }

  ThreadHold bg_error_hold;
  std::atomic<bool> disable_auto_recovery{false};

 private:
  // REQUIRES: mutex_ held.
  bool WaitLocked(const bool* flag) {
    const uint64_t deadline =
        SystemClock::Default()->NowMicros() + TestEvent::kTimeoutMicros;
    while (!*flag) {
      if (cv_.TimedWait(deadline)) {
        return *flag;
      }
    }
    return true;
  }

  std::atomic<bool> hold_next_bg_error_{false};
  port::Mutex mutex_;
  port::CondVar cv_;
  bool recovered_ = false;
  bool ended_ = false;
  std::string end_error_;
};

// A sync write batch spans two column families. Its WAL record is written,
// and then the MANIFEST commit of the synced WAL sizes fails with a retryable
// error, while VersionSet::io_status() stays OK. The write path sets a hard
// error, and automatic recovery flushes every column family and switches to a
// new WAL. After the recovery, Get(), iterators and GetUpdatesSince() do not
// return any part of the failed write. A later flush of only one column family
// and a reopen do not bring back any part of it either. Obsolete WALs are kept
// in the archive, so GetUpdatesSince() can still read the failed record. The
// test runs with the default write path, with enable_pipelined_write and with
// two_write_queues. With two_write_queues, it fails the first and, in another
// run, the second of the two MANIFEST commits of the sync write. Each mode
// runs with and without a WAL termination point in the batch.
TEST_F(DBErrorHandlingFSTest, FailedWalManifestCommitWriteGoneAfterRecovery) {
  // Mode 0 is the default write path, mode 1 enable_pipelined_write, mode 2
  // two_write_queues with a failed first commit, and mode 3 two_write_queues
  // with a failed second commit.
  for (int run = 0; run < 8; ++run) {
    const int mode = run / 2;
    const bool wal_termination_point = (run % 2) == 1;
    SCOPED_TRACE("mode=" + std::to_string(mode) + " wal_termination_point=" +
                 std::to_string(wal_termination_point));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.track_and_verify_wals_in_manifest = true;
    options.avoid_flush_during_shutdown = true;
    options.max_bgerror_resume_count = 3;
    options.bgerror_resume_retry_interval = 1000;
    options.WAL_ttl_seconds = 1000;
    options.enable_pipelined_write = (mode == 1);
    options.two_write_queues = (mode >= 2);

    // Hold the automatic recovery until the test has checked the background
    // error, then wait until the recovery succeeds.
    SyncPoint::GetInstance()->LoadDependency(
        {{"FailedWalManifestCommitWriteGoneAfterRecovery:ReleaseRecovery",
          "RecoverFromRetryableBGIOError:BeforeStart"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess",
          "FailedWalManifestCommitWriteGoneAfterRecovery:RecoveryDone"}});
    SyncPoint::GetInstance()->EnableProcessing();
    IOStatus error = IOStatus::IOError("injected retryable MANIFEST error");
    error.SetRetryable(true);
    // The helper writes "a" and "c0" with sequence numbers 1 and 2, so the
    // failed write has 3 to 5.
    Status write_status = OpenAndFailWalManifestCommitOfSyncWrite(
        options, error, /*failed_commit=*/mode == 3 ? 2 : 1,
        wal_termination_point);
    ASSERT_EQ(write_status.code(), Status::Code::kIOError)
        << write_status.ToString();
    ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
              Status::Severity::kHardError);
    constexpr SequenceNumber kFailedFirstSeq = 3;

    TEST_SYNC_POINT(
        "FailedWalManifestCommitWriteGoneAfterRecovery:ReleaseRecovery");
    TEST_SYNC_POINT(
        "FailedWalManifestCommitWriteGoneAfterRecovery:RecoveryDone");
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->LoadDependency({});
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(dbfull()->TEST_GetBGError());

    auto check_failed_write_gone = [&]() {
      ASSERT_EQ(Get(0, "b1"), "NOT_FOUND");
      ASSERT_EQ(Get(0, "b2"), "NOT_FOUND");
      ASSERT_EQ(Get(1, "c1"), "NOT_FOUND");
      ASSERT_EQ(Contents(0), "(a->va)");
      ASSERT_EQ(Contents(1), "(c0->vc0)");
    };
    check_failed_write_gone();

    // A later write gets a sequence number above the failed write.
    WriteOptions sync_write_options;
    sync_write_options.sync = true;
    ASSERT_OK(db_->Put(sync_write_options, "d", "vd"));
    ASSERT_EQ(db_->GetLatestSequenceNumber(), kFailedFirstSeq + 3);

    // A WAL iterator stops before the failed record. One that starts after
    // the failed write returns the later write.
    std::unique_ptr<WalIterator> gap_iter;
    Status gap_status = db_->GetUpdatesSince(kFailedFirstSeq, &gap_iter);
    ASSERT_EQ(gap_status.code(), Status::Code::kNotFound)
        << gap_status.ToString();
    ASSERT_NE(gap_iter, nullptr);
    ASSERT_FALSE(gap_iter->Valid());
    gap_iter.reset();
    std::unique_ptr<WalIterator> after_iter;
    ASSERT_OK(db_->GetUpdatesSince(kFailedFirstSeq + 3, &after_iter));
    ASSERT_TRUE(after_iter->Valid());
    ASSERT_EQ(after_iter->GetBatch().sequence, kFailedFirstSeq + 3);
    after_iter.reset();

    ASSERT_OK(Flush(1));
    ReopenWithColumnFamilies({"default", "pikachu"}, options);
    ASSERT_EQ(Get(0, "d"), "vd");
    ASSERT_OK(Delete(0, "d"));
    check_failed_write_gone();
    Destroy(options);
  }
}

// Same failed write as in FailedWalManifestCommitWriteGoneAfterRecovery, but
// the DB is reopened before recovery retires the WAL with the failed record.
// The test runs twice: with a retryable error and automatic recovery turned
// off, and with a non-retryable error, which is a fatal error. In both runs,
// writes and flushes stay stopped, so a flush of only one column family
// cannot make the reopen bring back only part of the failed write. The reopen
// replays the whole failed write, like any write that returned an error but
// reached the WAL before a crash.
TEST_F(DBErrorHandlingFSTest, FailedWalManifestCommitReopenBeforeRecovery) {
  for (bool retryable : {true, false}) {
    SCOPED_TRACE("retryable=" + std::to_string(retryable));
    Options options = GetDefaultOptions();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.track_and_verify_wals_in_manifest = true;
    options.avoid_flush_during_shutdown = true;
    options.max_bgerror_resume_count = 0;
    IOStatus error = IOStatus::IOError("injected MANIFEST error");
    error.SetRetryable(retryable);
    SyncPoint::GetInstance()->EnableProcessing();
    Status write_status =
        OpenAndFailWalManifestCommitOfSyncWrite(options, error);
    SyncPoint::GetInstance()->DisableProcessing();
    ASSERT_EQ(write_status.code(), Status::Code::kIOError)
        << write_status.ToString();
    ASSERT_EQ(dbfull()->TEST_GetBGError().severity(),
              retryable ? Status::Severity::kHardError
                        : Status::Severity::kFatalError);
    ASSERT_EQ(Get(0, "b1"), "NOT_FOUND");
    ASSERT_EQ(Get(1, "c1"), "NOT_FOUND");

    Status flush_status = Flush(1);
    ASSERT_EQ(flush_status.code(), Status::Code::kIOError)
        << flush_status.ToString();
    Status put_status = Put(0, "d", "vd");
    ASSERT_EQ(put_status.code(), Status::Code::kIOError)
        << put_status.ToString();

    Close();
    ASSERT_OK(TryReopenWithColumnFamilies({"default", "pikachu"}, options));
    ASSERT_EQ(Get(0, "a"), "va");
    ASSERT_EQ(Get(1, "c0"), "vc0");
    ASSERT_EQ(Get(0, "b1"), "vb1");
    ASSERT_EQ(Get(0, "b2"), "vb2");
    ASSERT_EQ(Get(1, "c1"), "vc1");
    ASSERT_EQ(Get(0, "d"), "NOT_FOUND");
    Destroy(options);
  }
}

// Tests for the quarantine of the files of a failed MANIFEST write.
// Background: when a MANIFEST write fails, the failed record can still be in
// the MANIFEST that CURRENT names. So RocksDB quarantines the new files of the
// failed batch and keeps them until a new MANIFEST is written.
// VersionSet::io_status() keeps the MANIFEST write error until then. Callers
// that fail for their own reason during that time must report their own error.
class DBManifestErrorQuarantineTest : public DBErrorHandlingFSTest {
 protected:
  // Makes a MANIFEST write fail with the given error after its record is
  // synced. The callback injects the error only while *armed is true, and it
  // sets *armed to false when it does, so it fails one MANIFEST write each
  // time it is armed.
  static void InjectManifestErrorAfterSync(std::atomic<bool>* armed,
                                           const IOStatus& error) {
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest",
        [armed, error](void* arg) {
          if (armed->exchange(false)) {
            *static_cast<IOStatus*>(arg) = error;
          }
        });
  }

  // Same, with an IOError that is retryable or not.
  static void InjectManifestErrorAfterSync(std::atomic<bool>* armed,
                                           bool retryable) {
    IOStatus error = IOStatus::IOError("injected MANIFEST error");
    error.SetRetryable(retryable);
    InjectManifestErrorAfterSync(armed, error);
  }

  std::vector<uint64_t> GetQuarantine() {
    const autovector<uint64_t>& files = dbfull()->TEST_GetFilesToQuarantine();
    return std::vector<uint64_t>(files.begin(), files.end());
  }

  // Leaves an old MANIFEST write error in io_status() with no background
  // error, and then runs a SetOptions() call that succeeds. The DB must have
  // the column family handles_[1]. The steps are:
  // 1. A DropColumnFamily() MANIFEST write fails with a non-retryable IOError
  //    after its record is synced. That call sets no background error.
  // 2. SetOptions() succeeds. It writes nothing to the MANIFEST, so the error
  //    stays in io_status().
  // The caller must enable sync point processing, and must not arm the
  // MANIFEST error injection itself.
  void FailDropColumnFamilyThenSetOptions() {
    FailDropColumnFamilyThenSetOptions(NonRetryableManifestError());
  }

  // A non-retryable IOError for a MANIFEST write.
  static IOStatus NonRetryableManifestError() {
    IOStatus error = IOStatus::IOError("injected MANIFEST error");
    error.SetRetryable(false);
    return error;
  }

  // Same, with the given error for the DropColumnFamily() MANIFEST write.
  void FailDropColumnFamilyThenSetOptions(const IOStatus& old_error) {
    std::atomic<bool> fail_manifest{true};
    InjectManifestErrorAfterSync(&fail_manifest, old_error);
    // The callback points to fail_manifest on this stack, so remove it on
    // every return, also when an ASSERT fails.
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(old_error.code(), db_->DropColumnFamily(handles_[1]).code());
    ASSERT_FALSE(fail_manifest.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_OK(
        dbfull()->SetOptions({{"level0_file_num_compaction_trigger", "20"}}));
  }

  void CheckSetOptionsKeepsQuarantine(bool retryable);
  void CheckLaterManifestErrorQuarantinesItsFiles(bool set_options_between);

  // Leaves an old MANIFEST write error in io_status() with no background
  // error, and quarantined files. The default column family must have two L0
  // files that do not overlap, and levels 1 and 2 must be empty. PromoteL0()
  // moves the two files to level 2, and its MANIFEST write fails with a
  // non-retryable IOError after its record is synced. PromoteL0() sets no
  // background error, and the two files of its edit are quarantined.
  // The caller must enable sync point processing, and must not arm the
  // MANIFEST error injection itself.
  void FailPromoteL0() {
    std::atomic<bool> fail_manifest{true};
    InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/false);
    // See FailDropColumnFamilyThenSetOptions().
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(Status::Code::kIOError,
              experimental::PromoteL0(db_.get(), db_->DefaultColumnFamily(),
                                      /*target_level=*/2)
                  .code());
    ASSERT_FALSE(fail_manifest.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_EQ(2, GetQuarantine().size());
  }

  // Opens a DB for the direct-clear tests, with two L0 files that do not
  // overlap, as FailPromoteL0() needs.
  void OpenWithTwoL0Files(const Options& options) {
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(1), "val1"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put(Key(2), "val2"));
    ASSERT_OK(Flush());
    ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
    ASSERT_EQ(2, NumTableFilesAtLevel(0));
  }

  // Checks the data of OpenWithTwoL0Files() and Key(3) after a reopen.
  void ReopenAndCheckTwoL0FilesData(const Options& options) {
    Close();
    ASSERT_OK(TryReopen(options));
    EXPECT_EQ("val1", Get(Key(1)));
    EXPECT_EQ("val2", Get(Key(2)));
    EXPECT_EQ("val3", Get(Key(3)));
    Destroy(options);
  }

  void CheckDirectClearWritesNewManifest(bool set_options_between);
  void CheckFatalManifestWriteErrorOverrideAllowsRetryAndRecovery(
      bool direct_clear);
  void CheckRecoveryReportsOwnManifestWriteError(bool automatic);
  void CheckCompactionCommitReportsOwnError(bool compact_files);

  // The DBImpl::BackgroundCompaction() paths that commit without a
  // CompactionJob.
  enum class CommitWithoutJob { kTrivialMove, kFIFODeletion, kTrivialCopy };
  void CheckCommitWithoutJobReportsOwnError(CommitWithoutJob path,
                                            const IOStatus& old_error);
  void CheckCompactionCommitReportsNonIOError(bool trivial_move,
                                              bool compact_files);

  // Calls that write the MANIFEST and are not a flush or compaction.
  enum class ManifestWriter {
    // DB::SyncWAL() records the synced WALs (ApplyWALToManifest()).
    kSyncWAL,
    // A write with WriteOptions::sync records the synced WAL
    // (ApplyWALToManifestAfterWALWrite()).
    kSyncWrite,
    // SetOptions() records the new OPTIONS file number (WriteOptionsFile()).
    kSetOptions,
    // A file ingestion commits its files.
    kIngestion,
  };
  void CheckManifestWriterReportsOwnError(ManifestWriter writer);
  void OpenWithFailedSeqnoTimeCommit(const Options& options,
                                     const std::vector<std::string>& cf_names,
                                     const IOStatus& error,
                                     const IOStatus& later_error,
                                     Status* open_status);

  // Prepares a DB with WAL tracking in which the next memtable switch of the
  // default column family records the WALs that are no longer needed
  // (DeleteWalsBefore()) in the MANIFEST. The DB must have the column families
  // handles_[1] and handles_[2]. The steps are:
  // 1. A write to handles_[2] keeps the current WAL needed.
  // 2. The default column family is flushed, which starts a new WAL. The
  //    MANIFEST still records the older WAL as needed, because of step 1.
  // 3. handles_[2] is dropped. Nothing records in the MANIFEST that the older
  //    WAL is no longer needed.
  // 4. A write to the default column family. The next switch then finds that
  //    the older WAL is no longer needed and writes the edit.
  // The caller can add steps between 3 and 4 with `before_last_write`.
  void PrepareWALDeletionAtNextSwitch(
      const std::function<void()>& before_last_write);

  // Runs DB::Close() on another thread. While the close runs, this function
  // calls while_closing() on the calling thread, and then waits for the close
  // until TestEvent::kTimeoutMicros. Returns true if the close returned in
  // time.
  // If it did not, this calls unblock(), which must let the close finish,
  // signals bg_cv_, and joins the close thread, so a broken test fails
  // instead of hanging. *close_status gets the status of the close.
  bool CloseOnOtherThread(const std::function<void()>& while_closing,
                          const std::function<void()>& unblock,
                          Status* close_status) {
    TestEvent closed;
    Status result;
    port::Thread close_thread([this, &closed, &result]() {
      result = db_->Close();
      closed.Set();
    });
    while_closing();
    const bool in_time = closed.Wait();
    if (!in_time) {
      unblock();
      dbfull()->TEST_SignalAllBgCv();
    }
    close_thread.join();
    *close_status = result;
    return in_time;
  }
};

// A flush writes its MANIFEST record, and then the MANIFEST write reports an
// error. The record can still be in the MANIFEST that CURRENT names, so the
// flushed SST is quarantined and must not be deleted until a new MANIFEST is
// written. SetOptions() also runs a LogAndApply(), but it writes nothing to the
// MANIFEST, so it must keep the SST in the quarantine. The test runs
// SetOptions() while the flush thread waits before its own purge of obsolete
// files, as in the crash test that found this. The flush thread waits in the
// listener's OnBackgroundError(), which holds no DB mutex. If SetOptions()
// cleared the quarantine, that purge would delete the SST, and the next open
// would fail because the MANIFEST still names it.
//
// A non-retryable error is a fatal error, so the DB stays stopped, and the
// test checks the data after a close and reopen. A retryable error allows
// recovery, so the test calls Resume(). Resume() writes a new MANIFEST, so it
// clears the quarantine.
void DBManifestErrorQuarantineTest::CheckSetOptionsKeepsQuarantine(
    bool retryable) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  // In the retryable case, this turns off automatic recovery, which would
  // write a new MANIFEST before the test checks the quarantine.
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  // Flush() can return before its thread finished the purge. Wait for it, so
  // that the purge checked below is the one of the failed flush.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(Key(2), "val2"));

  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(&fail_manifest, retryable);
  SyncPoint::GetInstance()->EnableProcessing();
  listener->HoldNextBackgroundError();
  // Release the flush thread on every return, also when an ASSERT fails.
  Defer release_flush([&listener]() { listener->bg_error_hold.Release(); });
  // The flush cannot finish while its thread waits in the listener, so the
  // test does not wait for it.
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  ASSERT_TRUE(listener->bg_error_hold.WaitUntilHeld());
  ASSERT_FALSE(fail_manifest.load());

  const std::vector<uint64_t> quarantined = GetQuarantine();
  ASSERT_EQ(1, quarantined.size());
  const std::string flushed_sst = MakeTableFileName(dbname_, quarantined[0]);
  ASSERT_OK(env_->FileExists(flushed_sst));

  ASSERT_OK(
      dbfull()->SetOptions({{"level0_file_num_compaction_trigger", "20"}}));
  EXPECT_EQ(quarantined, GetQuarantine());
  // Let the flush thread run its purge, and wait until it is done.
  listener->bg_error_hold.Release();
  ASSERT_EQ(Status::Code::kIOError,
            dbfull()->TEST_WaitForBackgroundWork().code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // The flush thread's purge scanned all files, because the flush failed.
  EXPECT_OK(env_->FileExists(flushed_sst));
  EXPECT_EQ(quarantined, GetQuarantine());

  if (retryable) {
    ASSERT_OK(dbfull()->Resume());
    EXPECT_TRUE(GetQuarantine().empty());
  }

  Close();
  // In the fatal case, the reopen reads the MANIFEST that still holds the
  // failed flush record.
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest,
       SetOptionsKeepsQuarantineAfterFatalManifestError) {
  CheckSetOptionsKeepsQuarantine(/*retryable=*/false);
}

TEST_F(DBManifestErrorQuarantineTest,
       SetOptionsKeepsQuarantineAfterRetryableManifestError) {
  CheckSetOptionsKeepsQuarantine(/*retryable=*/true);
}

// A MANIFEST write can fail while io_status() still holds an earlier MANIFEST
// write error. The second failure must also quarantine the files of its own
// batch. The test runs this sequence:
// 1. A DropColumnFamily() MANIFEST write fails after its record is synced.
//    This sets io_status(), but it sets no background error.
// 2. If set_options_between is true, SetOptions() succeeds. It writes nothing
//    to the MANIFEST, so it keeps the error in io_status(). Then a
//    SetOptions() call with an invalid value fails, and it must not set the
//    old error from io_status() as a background error.
// 3. A flush starts a new MANIFEST, because the failed write closed the old
//    one. CURRENT is renamed to the new MANIFEST, but SetCurrentFile() reports
//    an error, as a failed directory sync would.
// CURRENT names the new MANIFEST, and that MANIFEST lists the flushed SST. If
// the flush did not quarantine the SST, the flush thread's purge would delete
// it, and the next open would fail.
void DBManifestErrorQuarantineTest::CheckLaterManifestErrorQuarantinesItsFiles(
    bool set_options_between) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  // With two column families, a flush first syncs the closed WAL and records
  // that in its own MANIFEST write. Turning off WAL tracking removes that
  // write, so the injected CURRENT error hits the flush result.
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);

  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  // See CheckSetOptionsKeepsQuarantine().
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(Key(2), "val2"));

  std::atomic<bool> fail_manifest{true};
  std::atomic<bool> fail_current{false};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/false);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSetCurrentFile", [&](void* arg) {
        if (fail_current.exchange(false)) {
          *static_cast<IOStatus*>(arg) =
              IOStatus::IOError("injected CURRENT error");
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_EQ(Status::Code::kIOError, db_->DropColumnFamily(handles_[1]).code());
  ASSERT_FALSE(fail_manifest.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  if (set_options_between) {
    ASSERT_OK(
        dbfull()->SetOptions({{"level0_file_num_compaction_trigger", "20"}}));
    ASSERT_EQ(Status::Code::kInvalidArgument,
              dbfull()
                  ->SetOptions(
                      {{"level0_file_num_compaction_trigger", "not_a_number"}})
                  .code());
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }

  fail_current.store(true);
  ASSERT_EQ(Status::Code::kIOError, Flush().code());
  ASSERT_FALSE(fail_current.load());
  // Flush() can return before its thread finished the purge. Wait for it.
  ASSERT_EQ(Status::Code::kIOError,
            dbfull()->TEST_WaitForBackgroundWork().code());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // The flushed SST and the old MANIFEST are quarantined.
  EXPECT_EQ(2, GetQuarantine().size());

  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, LaterManifestErrorQuarantinesItsFiles) {
  CheckLaterManifestErrorQuarantinesItsFiles(/*set_options_between=*/false);
}

TEST_F(DBManifestErrorQuarantineTest,
       LaterManifestErrorAfterSetOptionsQuarantinesItsFiles) {
  CheckLaterManifestErrorQuarantinesItsFiles(/*set_options_between=*/true);
}

// A batch can fail before any MANIFEST I/O. Its MANIFEST I/O status is then
// OK, but it must not clear the quarantine of an earlier failed MANIFEST write.
// The test runs this sequence:
// 1. A compaction starts, and the test holds it after it wrote its output.
// 2. A flush's MANIFEST write fails after its record is synced, so the flushed
//    SST is quarantined.
// 3. The test releases the compaction. A running compaction does not check
//    the background error again, so it commits. With paranoid_checks, its
//    commit fails in LoadTableHandlers(), before it writes a new MANIFEST.
// The old MANIFEST can still hold the failed flush record, so the flushed SST
// must stay on disk, and the next open must succeed.
TEST_F(DBManifestErrorQuarantineTest,
       FailureBeforeManifestWriteKeepsQuarantine) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = 2;
  DestroyAndReopen(options);

  // The two L0 files overlap, so the compaction is not a trivial move.
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Put(Key(2), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  // Flush() can return before its thread finished the purge. Wait for it, so
  // that only the failed flush below reaches the ContextCleanedUp sync point.
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(Key(3), "val3"));

  std::atomic<bool> fail_manifest{false};
  std::atomic<bool> fail_load{false};
  std::atomic<int> load_failures{0};
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BackgroundCompaction:NonTrivial:BeforeRun",
        "FailureBeforeManifestWriteKeepsQuarantine:CompactionStarted"},
       {"FailureBeforeManifestWriteKeepsQuarantine:ReleaseCompaction",
        "DBImpl::BackgroundCompaction:NonTrivial:AfterRun"},
       {"DBImpl::BackgroundCallFlush:ContextCleanedUp",
        "FailureBeforeManifestWriteKeepsQuarantine:FlushPurgeDone"}});
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/false);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        if (fail_load.load()) {
          *static_cast<Status*>(arg) =
              Status::Corruption("injected table load error");
          load_failures.fetch_add(1);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(dbfull()->SetOptions({{"disable_auto_compactions", "false"}}));
  TEST_SYNC_POINT(
      "FailureBeforeManifestWriteKeepsQuarantine:CompactionStarted");

  fail_manifest.store(true);
  ASSERT_EQ(Status::Code::kIOError, Flush().code());
  ASSERT_FALSE(fail_manifest.load());
  TEST_SYNC_POINT("FailureBeforeManifestWriteKeepsQuarantine:FlushPurgeDone");
  const std::vector<uint64_t> quarantined = GetQuarantine();
  ASSERT_EQ(1, quarantined.size());
  const std::string flushed_sst = MakeTableFileName(dbname_, quarantined[0]);
  ASSERT_OK(env_->FileExists(flushed_sst));

  fail_load.store(true);
  TEST_SYNC_POINT(
      "FailureBeforeManifestWriteKeepsQuarantine:ReleaseCompaction");
  ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->ClearTrace();
  // The compaction commit reached LoadTableHandlers() and failed there.
  EXPECT_GT(load_failures.load(), 0);
  EXPECT_EQ(quarantined, GetQuarantine());
  EXPECT_OK(env_->FileExists(flushed_sst));

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Destroy(options);
}

// An atomic flush checks io_status() before it installs its result, to stop
// waiting when the flush that it waits for failed its MANIFEST write. The test
// leaves an old MANIFEST write error in io_status(), with no background error,
// and a SetOptions() call after it. An atomic flush that does not wait for
// another flush must not take that old error as its own while no background
// error is set. It installs its result, which writes a new MANIFEST and clears
// the old error. If it took the old error, it would set it as a fatal
// background error, and only a reopen could recover the DB.
TEST_F(DBManifestErrorQuarantineTest, AtomicFlushIgnoresOldManifestError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.atomic_flush = true;
  // With two column families, a flush first syncs the closed WAL and records
  // that in its own MANIFEST write. That write would start a new MANIFEST and
  // clear the old error before the atomic flush checks it. Turning off WAL
  // tracking removes that write.
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(2), "val2"));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();
  ASSERT_OK(Flush());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  EXPECT_OK(Put(Key(3), "val3"));

  // The flush wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
}

// An atomic flush must not install while a background error is set, also when
// it does not wait for another flush. The test leaves an old MANIFEST write
// error in io_status(), with no background error, and a SetOptions() call
// after it. Then it starts an atomic flush, and while the flush writes its
// SST, the test sets a fatal background error. The fatal error stops the DB.
// The flush must return an error and must not write a new MANIFEST or add an
// L0 file. If the flush ignored the old error here, it would install, because
// the check after its wait looks only at the recovery error while the DB is
// stopped, and no recovery runs.
TEST_F(DBManifestErrorQuarantineTest, AtomicFlushDoesNotInstallAfterBGError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.atomic_flush = true;
  // See AtomicFlushIgnoresOldManifestError.
  options.track_and_verify_wals_in_manifest = false;
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(2), "val2"));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();
  const int old_l0_files = NumTableFilesAtLevel(0);
  std::atomic<bool> set_bg_error{true};
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:s", [&](void*) {
        if (set_bg_error.exchange(false)) {
          dbfull()->TEST_SetBGError(IOStatus::IOError("injected fatal error"),
                                    BackgroundErrorReason::kManifestWrite);
        }
      });
  Status s = Flush();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(set_bg_error.load());
  EXPECT_EQ(Status::Code::kIOError, s.code());
  EXPECT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());
  EXPECT_EQ(old_manifest, dbfull()->TEST_Current_Manifest_FileNo());
  EXPECT_EQ(old_l0_files, NumTableFilesAtLevel(0));

  // No new MANIFEST was written, so the reopen reads the old MANIFEST, which
  // holds the synced drop record. The column family is gone, and Key(2) comes
  // back from the WAL.
  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Close();
  Destroy(options);
}

// A compaction keeps its own I/O error when io_status() holds an old MANIFEST
// write error. The test leaves an old non-retryable MANIFEST write error in
// io_status(), with no background error, and a SetOptions() call after it.
// Then a compaction fails to create its output file with a retryable error.
// The compaction never reaches its commit, so the old error is not its error.
// With automatic recovery turned off, a retryable error stops writes as a hard
// error, and Resume() recovers. Resume() also writes a new MANIFEST, because
// io_status() holds the old error, and that clears it. If the compaction took
// the old non-retryable error, the background error would be fatal, and
// Resume() would fail.
TEST_F(DBManifestErrorQuarantineTest, CompactionKeepsOwnErrorAfterOldError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  // The two L0 files overlap, so the compaction is not a trivial move.
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Put(Key(2), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());

  IOStatus output_error = IOStatus::IOError("injected output file error");
  output_error.SetRetryable(true);
  std::atomic<bool> fail_output{true};
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::OpenCompactionOutputFile", [&](void*) {
        if (fail_output.exchange(false)) {
          fault_fs_->SetFilesystemActive(false, output_error);
        }
      });
  Status s = db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
  ASSERT_FALSE(fail_output.load());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(Status::Code::kIOError, s.code());
  Status bg_error = dbfull()->TEST_GetBGError();
  ASSERT_EQ(Status::Code::kIOError, bg_error.code());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();
  ASSERT_OK(dbfull()->Resume());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  EXPECT_EQ(0, NumTableFilesAtLevel(0));

  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Close();
  Destroy(options);
}

// An atomic flush that does not wait for another flush must not take an old
// MANIFEST write error as its own while only a soft background error is set.
// A soft error does not stop the DB, and the code after the wait returns the
// soft error without installing the flush. The test leaves an old
// non-retryable MANIFEST write error in io_status(), with no background error,
// and a SetOptions() call after it. Then it sets a soft compaction NoSpace
// error, with automatic recovery turned off so that the error stays. The
// atomic flush must fail with that NoSpace error, which becomes a hard error,
// and Resume() must recover. If the flush took the old error, it would set it
// as a fatal background error, and only a reopen could recover the DB.
TEST_F(DBManifestErrorQuarantineTest,
       AtomicFlushKeepsSoftErrorAfterOldManifestError) {
  auto listener = std::make_shared<QuarantineTestListener>();
  listener->disable_auto_recovery.store(true);
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.atomic_flush = true;
  options.listeners.emplace_back(listener);
  // See AtomicFlushIgnoresOldManifestError.
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(2), "val2"));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  SyncPoint::GetInstance()->DisableProcessing();
  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_EQ(Status::Severity::kSoftError,
            dbfull()->TEST_GetBGError().severity());
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();

  Status s = Flush();
  EXPECT_EQ(Status::Code::kIOError, s.code());
  EXPECT_EQ(Status::SubCode::kNoSpace, s.subcode());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::SubCode::kNoSpace, bg_error.subcode());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());
  EXPECT_EQ(old_manifest, dbfull()->TEST_Current_Manifest_FileNo());

  ASSERT_OK(dbfull()->Resume());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  EXPECT_OK(Put(Key(3), "val3"));

  // Resume() wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
}

// The SstFileManager recovers from a soft NoSpace error by clearing the error
// directly, without DBImpl::ResumeImpl(). An older failed MANIFEST write can
// still have files in the quarantine and an error in io_status(), because
// some calls, such as PromoteL0(), set no background error when their MANIFEST
// write fails. The direct clear writes a new MANIFEST first, which empties
// the quarantine and clears the old error at once (see
// ErrorHandler::WriteNewManifestBeforeDirectClear()). The test runs this
// sequence:
// 1. PromoteL0() fails its MANIFEST write (see FailPromoteL0()).
// 2. If set_options_between is true, SetOptions() succeeds. It keeps the
//    quarantine and the error in io_status().
// 3. A soft compaction NoSpace error is set, and the SstFileManager clears it.
// The test checks that the error is cleared, that the quarantine is empty,
// that a new MANIFEST was written, that the purge of the direct clear deleted
// the old MANIFEST, and that the reopen has the data.
void DBManifestErrorQuarantineTest::CheckDirectClearWritesNewManifest(
    bool set_options_between) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());
  SyncPoint::GetInstance()->DisableProcessing();
  if (set_options_between) {
    ASSERT_OK(
        dbfull()->SetOptions({{"level0_file_num_compaction_trigger", "20"}}));
  }
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(listener->WaitForRecovery());
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_TRUE(GetQuarantine().empty());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  EXPECT_TRUE(
      env_->FileExists(DescriptorFileName(dbname_, old_manifest)).IsNotFound());
  ASSERT_OK(Put(Key(3), "val3"));

  ReopenAndCheckTwoL0FilesData(options);
}

TEST_F(DBManifestErrorQuarantineTest, DirectClearWritesNewManifest) {
  CheckDirectClearWritesNewManifest(/*set_options_between=*/false);
}

TEST_F(DBManifestErrorQuarantineTest,
       DirectClearAfterSetOptionsWritesNewManifest) {
  CheckDirectClearWritesNewManifest(/*set_options_between=*/true);
}

// When the new MANIFEST write of the direct clear fails, the soft error must
// not be cleared. The failed write sets its own error, and the SstFileManager
// retries the recovery later. The test runs the sequence of
// CheckDirectClearWritesNewManifest() without SetOptions(), and makes the new
// MANIFEST write of the direct clear fail with a NoSpace error. It holds the
// SstFileManager thread after that first attempt, and checks that the
// background error is the hard NoSpace error of the failed write and that the
// files of PromoteL0() are still quarantined. Then it lets the SstFileManager
// retry, and checks that the retry recovers the DB.
TEST_F(DBManifestErrorQuarantineTest, DirectClearKeepsErrorIfManifestFails) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());
  const std::vector<uint64_t> promoted = GetQuarantine();
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();

  std::atomic<bool> fail_new_manifest{true};
  InjectManifestErrorAfterSync(&fail_new_manifest,
                               IOStatus::NoSpace("injected MANIFEST error"));
  ThreadHold first_attempt;
  std::atomic<int> attempts{0};
  SyncPoint::GetInstance()->SetCallBack("SstFileManagerImpl::ErrorCleared",
                                        [&](void*) {
                                          if (attempts.fetch_add(1) == 0) {
                                            first_attempt.Hold();
                                          }
                                        });
  // Release the SstFileManager thread on every return, also when an ASSERT
  // fails.
  Defer release_attempt([&first_attempt]() { first_attempt.Release(); });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(first_attempt.WaitUntilHeld());
  EXPECT_FALSE(fail_new_manifest.load());
  EXPECT_FALSE(listener->Recovered());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::SubCode::kNoSpace, bg_error.subcode());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());
  const std::vector<uint64_t> quarantined = GetQuarantine();
  for (uint64_t file_number : promoted) {
    EXPECT_NE(quarantined.end(),
              std::find(quarantined.begin(), quarantined.end(), file_number));
  }
  EXPECT_EQ(old_manifest, dbfull()->TEST_Current_Manifest_FileNo());

  first_attempt.Release();
  ASSERT_TRUE(listener->WaitForRecovery());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_TRUE(GetQuarantine().empty());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  ASSERT_OK(Put(Key(3), "val3"));

  ReopenAndCheckTwoL0FilesData(options);
}

// When the new MANIFEST write of the direct clear fails with a non-retryable
// IOError, the background error becomes fatal. The test runs the sequence of
// DirectClearKeepsErrorIfManifestFails with that error. It checks that the
// background error is the fatal error of the failed write, that the files of
// PromoteL0() are still quarantined, and that the DB closes and reopens with
// the data. The reopen reads the old MANIFEST, because CURRENT was not renamed
// to the failed new MANIFEST.
TEST_F(DBManifestErrorQuarantineTest, DirectClearStopsOnFatalManifestError) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());
  const std::vector<uint64_t> promoted = GetQuarantine();

  std::atomic<bool> fail_new_manifest{true};
  InjectManifestErrorAfterSync(&fail_new_manifest, /*retryable=*/false);
  ThreadHold first_attempt;
  std::atomic<int> attempts{0};
  SyncPoint::GetInstance()->SetCallBack("SstFileManagerImpl::ErrorCleared",
                                        [&](void*) {
                                          if (attempts.fetch_add(1) == 0) {
                                            first_attempt.Hold();
                                          }
                                        });
  // See DirectClearKeepsErrorIfManifestFails.
  Defer release_attempt([&first_attempt]() { first_attempt.Release(); });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(first_attempt.WaitUntilHeld());
  EXPECT_FALSE(fail_new_manifest.load());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code());
  EXPECT_EQ(Status::Severity::kFatalError, bg_error.severity());
  const std::vector<uint64_t> quarantined = GetQuarantine();
  for (uint64_t file_number : promoted) {
    EXPECT_NE(quarantined.end(),
              std::find(quarantined.begin(), quarantined.end(), file_number));
  }
  first_attempt.Release();

  Close();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_FALSE(listener->Recovered());
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

// During SstFileManager-driven recovery (either direct-clear from a soft
// NoSpace error or ResumeImpl() from a hard NoSpace error), if creating the
// replacement MANIFEST fails with an IOStatus carrying kFatalError and an
// EventListener downgrades *bg_error to kHardError, RecoverFromBGError() must
// cap its returned severity to bg_error_.severity() so SstFileManagerImpl
// retries instead of dropping the DB while recovery_in_prog_ remains true.
void DBManifestErrorQuarantineTest::
    CheckFatalManifestWriteErrorOverrideAllowsRetryAndRecovery(
        bool direct_clear) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }

  class DowngradeManifestErrorListener : public EventListener {
   public:
    explicit DowngradeManifestErrorListener(FaultInjectionTestFS* fault_fs)
        : fault_fs_(fault_fs) {}

    void OnBackgroundError(BackgroundErrorReason reason,
                           Status* bg_error) override {
      if (reason == BackgroundErrorReason::kManifestWrite &&
          bg_error->severity() >= Status::Severity::kFatalError) {
        fault_fs_->SetFilesystemActive(true);
        handled_fatal_manifest_error_.store(true);
        *bg_error = Status(*bg_error, Status::Severity::kHardError);
      }
    }

    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      EXPECT_FALSE(bg_error.ok());
    }

    void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
      if (info.new_bg_error.ok()) {
        recovery_succeeded_.Set();
      }
    }

    bool HandledFatalManifestError() const {
      return handled_fatal_manifest_error_.load();
    }
    bool WaitForRecovery() { return recovery_succeeded_.Wait(); }

   private:
    FaultInjectionTestFS* fault_fs_;
    std::atomic<bool> handled_fatal_manifest_error_{false};
    TestEvent recovery_succeeded_;
  };

  std::shared_ptr<DowngradeManifestErrorListener> listener =
      std::make_shared<DowngradeManifestErrorListener>(fault_fs_.get());
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  options.sst_file_manager.reset(NewSstFileManager(fault_env_.get()));
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();

  std::atomic<int> recovery_attempts{0};
  ThreadHold first_attempt;
  TestEvent second_attempt;
  Defer cleanup([this, &first_attempt]() {
    first_attempt.Release();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
  });

  SyncPoint::GetInstance()->SetCallBack(
      "SstFileManagerImpl::ErrorCleared", [&](void*) {
        const int attempt = recovery_attempts.fetch_add(1);
        if (attempt == 0) {
          first_attempt.Hold();
        } else if (attempt == 1) {
          second_attempt.Set();
        }
      });

  IOStatus fatal_manifest_err = status_to_io_status(
      Status(IOStatus::IOError("Fatal replacement manifest error"),
             Status::Severity::kFatalError));
  ASSERT_EQ(Status::Severity::kFatalError, fatal_manifest_err.severity());
  fault_fs_->SetFilesystemActive(false, fatal_manifest_err);

  if (direct_clear) {
    dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                              BackgroundErrorReason::kCompaction);
  } else {
    dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected flush error"),
                              BackgroundErrorReason::kFlush);
  }

  ASSERT_TRUE(first_attempt.WaitUntilHeld());
  ASSERT_TRUE(listener->HandledFatalManifestError());
  const Status bg_err = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_err.code()) << bg_err.ToString();
  EXPECT_EQ(Status::Severity::kHardError, bg_err.severity());
  const Status recovery_err = dbfull()->TEST_GetRecoveryError();
  EXPECT_EQ(Status::Code::kIOError, recovery_err.code())
      << recovery_err.ToString();
  EXPECT_EQ(Status::Severity::kHardError, recovery_err.severity());
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  first_attempt.Release();
  ASSERT_TRUE(listener->WaitForRecovery());
  ASSERT_TRUE(second_attempt.Wait());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);

  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());
  EXPECT_TRUE(GetQuarantine().empty());
  EXPECT_GT(dbfull()->TEST_Current_Manifest_FileNo(), old_manifest);
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(db_->Close());

  ReopenAndCheckTwoL0FilesData(options);
}

TEST_F(DBManifestErrorQuarantineTest,
       DirectClearFatalManifestErrorLoweredByListenerAllowsRetryAndRecovery) {
  CheckFatalManifestWriteErrorOverrideAllowsRetryAndRecovery(
      /*direct_clear=*/true);
}

TEST_F(DBManifestErrorQuarantineTest,
       ResumeFatalManifestErrorLoweredByListenerAllowsRetryAndRecovery) {
  CheckFatalManifestWriteErrorOverrideAllowsRetryAndRecovery(
      /*direct_clear=*/false);
}

// The direct clear writes a new MANIFEST and runs a purge, and both release
// the DB mutex. A close that starts meanwhile waits on bg_cv_ until the
// recovery ends, so the direct clear must signal bg_cv_ when it ends. The
// test holds the direct clear after its purge, before it locks the DB mutex
// again. Then it starts DB::Close() on another thread, and releases the
// direct clear only when the close is in its wait loop (the
// DBImpl::CloseHelper:WaitForRecovery sync point, which runs with the DB
// mutex held just before the wait). So the direct clear ends after the close
// waits, and only its own signal can wake the close. The test checks that
// the close returns, and that the reopen has the data.
TEST_F(DBManifestErrorQuarantineTest, CloseDuringDirectClearReturns) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());

  ThreadHold direct_clear;
  SyncPoint::GetInstance()->SetCallBack(
      "ErrorHandler::WriteNewManifestBeforeDirectClear:AfterPurge",
      [&](void*) { direct_clear.Hold(); });
  TestEvent close_waits;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::CloseHelper:WaitForRecovery",
                                        [&](void*) { close_waits.Set(); });
  // Release the held direct clear on every return, also when an ASSERT fails.
  Defer release([&direct_clear]() { direct_clear.Release(); });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(direct_clear.WaitUntilHeld());

  Status close_status;
  const bool closed = CloseOnOtherThread(
      [&]() {
        EXPECT_TRUE(close_waits.Wait());
        direct_clear.Release();
      },
      [&]() { direct_clear.Release(); }, &close_status);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(closed);
  EXPECT_OK(close_status);

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

// A close must also return when the direct clear fails while the close
// waits. Then the direct clear ends its recovery with ShutdownInProgress, so
// the close does not wait for a later retry by the SstFileManager. On a disk
// that stays full, that retry may not come for a long time. The test uses its
// own SstFileManager, so the close does not join the SstFileManager thread,
// and holds that thread after its first attempt, to stand in for a disk that
// stays full. The two tests differ in how the direct clear fails:
// - CloseReturnsWhenDirectClearWriteFails holds the new MANIFEST write of the
//   direct clear, starts the close, and after the close ended the automatic
//   recovery (the PostEndAutoRecovery sync point), it fails that write with a
//   NoSpace error.
// - CloseReturnsWhenErrorSetDuringDirectClearPurge lets the write succeed,
//   holds the direct clear after its purge, starts the close, and sets a hard
//   background error while the close waits. Then ClearBGError() keeps the
//   error.
// Each test checks that the close returns, and that the reopen has the data.
TEST_F(DBManifestErrorQuarantineTest, CloseReturnsWhenDirectClearWriteFails) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  options.sst_file_manager.reset(NewSstFileManager(fault_env_.get()));
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());

  ThreadHold manifest_write;
  std::atomic<bool> hold_write{true};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (hold_write.exchange(false)) {
          manifest_write.Hold();
          *static_cast<IOStatus*>(arg) =
              IOStatus::NoSpace("injected MANIFEST error");
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "PostEndAutoRecovery", [&](void*) { manifest_write.Release(); });
  ThreadHold sfm_retry;
  std::atomic<bool> hold_sfm{true};
  SyncPoint::GetInstance()->SetCallBack("SstFileManagerImpl::ErrorCleared",
                                        [&](void*) {
                                          if (hold_sfm.exchange(false)) {
                                            sfm_retry.Hold();
                                          }
                                        });
  // Release both threads on every return, also when an ASSERT fails.
  Defer release([&manifest_write, &sfm_retry]() {
    manifest_write.Release();
    sfm_retry.Release();
  });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(manifest_write.WaitUntilHeld());

  Status close_status;
  const bool closed = CloseOnOtherThread([]() {},
                                         [&]() {
                                           manifest_write.Release();
                                           sfm_retry.Release();
                                         },
                                         &close_status);
  sfm_retry.Release();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(closed);
  EXPECT_OK(close_status);

  // The write failed, so the reopen reads the old MANIFEST.
  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest,
       CloseReturnsWhenErrorSetDuringDirectClearPurge) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  options.sst_file_manager.reset(NewSstFileManager(fault_env_.get()));
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());

  ThreadHold direct_clear;
  SyncPoint::GetInstance()->SetCallBack(
      "ErrorHandler::WriteNewManifestBeforeDirectClear:AfterPurge",
      [&](void*) { direct_clear.Hold(); });
  TestEvent close_waits;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::CloseHelper:WaitForRecovery",
                                        [&](void*) { close_waits.Set(); });
  ThreadHold sfm_retry;
  std::atomic<bool> hold_sfm{true};
  SyncPoint::GetInstance()->SetCallBack("SstFileManagerImpl::ErrorCleared",
                                        [&](void*) {
                                          if (hold_sfm.exchange(false)) {
                                            sfm_retry.Hold();
                                          }
                                        });
  // See CloseReturnsWhenDirectClearWriteFails.
  Defer release([&direct_clear, &sfm_retry]() {
    direct_clear.Release();
    sfm_retry.Release();
  });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(direct_clear.WaitUntilHeld());

  Status close_status;
  const bool closed = CloseOnOtherThread(
      [&]() {
        EXPECT_TRUE(close_waits.Wait());
        // A NoSpace error of a flush is a hard error.
        dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected hard error"),
                                  BackgroundErrorReason::kFlush);
        direct_clear.Release();
      },
      [&]() {
        direct_clear.Release();
        sfm_retry.Release();
      },
      &close_status);
  sfm_retry.Release();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(closed);
  EXPECT_OK(close_status);

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

// A foreground MANIFEST write can fail while the direct clear has released
// the DB mutex. That call sets no background error, and its files stay
// quarantined, so ClearBGError() finds a quarantine that is not empty while
// io_status() holds an error. The clear must still succeed. The test holds the
// direct clear after its purge, runs a PromoteL0() whose MANIFEST write fails,
// and then releases the direct clear. It checks that the soft error is
// cleared, that the files of the second PromoteL0() stay quarantined, that
// the next flush writes a new MANIFEST that empties the quarantine, and that
// the reopen has the data.
TEST_F(DBManifestErrorQuarantineTest,
       DirectClearWithForegroundManifestFailure) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());

  ThreadHold direct_clear;
  SyncPoint::GetInstance()->SetCallBack(
      "ErrorHandler::WriteNewManifestBeforeDirectClear:AfterPurge",
      [&](void*) { direct_clear.Hold(); });
  // The test arms this injection only while the direct clear waits. A
  // callback cannot be set or cleared while another callback runs, because
  // SyncPoint waits until no callback runs.
  std::atomic<bool> fail_manifest{false};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/false);
  // See CloseDuringDirectClearReturns.
  Defer release([&direct_clear]() { direct_clear.Release(); });

  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(direct_clear.WaitUntilHeld());
  // The new MANIFEST of the direct clear emptied the quarantine. The direct
  // clear wrote the two files at L0, so PromoteL0() can run again.
  ASSERT_TRUE(GetQuarantine().empty());
  fail_manifest.store(true);
  ASSERT_EQ(Status::Code::kIOError,
            experimental::PromoteL0(db_.get(), db_->DefaultColumnFamily(),
                                    /*target_level=*/2)
                .code());
  ASSERT_FALSE(fail_manifest.load());
  ASSERT_EQ(2, GetQuarantine().size());
  direct_clear.Release();

  ASSERT_TRUE(listener->WaitForRecovery());
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_EQ(2, GetQuarantine().size());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());
  EXPECT_TRUE(GetQuarantine().empty());

  ReopenAndCheckTwoL0FilesData(options);
}

// After the direct clear writes a new MANIFEST, the quarantine is empty, and
// the direct clear runs a full purge of obsolete files. The test makes a
// CompactFiles() commit fail with a NoSpace error. That is a soft compaction
// error, and the output SST of the compaction is quarantined. The output is
// in no Version, so it is an orphan file. The purge at the end of
// CompactFiles() keeps it, because the test holds the new MANIFEST write of
// the direct clear until CompactFiles() returned. Then the test lets the
// direct clear finish, and checks that the orphan output is deleted, that the
// input SSTs stay, and that the reopen has the data.
TEST_F(DBManifestErrorQuarantineTest, DirectClearPurgesQuarantinedFiles) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  // The two L0 files overlap, so the compaction is not a trivial move.
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Put(Key(2), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  std::vector<std::string> inputs;
  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  for (const auto& file : live_files) {
    inputs.push_back(file.directory + "/" + file.relative_filename);
  }
  ASSERT_EQ(2, inputs.size());

  // The first MANIFEST write (the CompactFiles() commit) fails. The second
  // one (the new MANIFEST of the direct clear) waits until the test releases
  // it.
  std::atomic<int> manifest_writes{0};
  ThreadHold manifest_write;
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        const int write = manifest_writes.fetch_add(1);
        if (write == 0) {
          *static_cast<IOStatus*>(arg) =
              IOStatus::NoSpace("injected MANIFEST error");
        } else if (write == 1) {
          manifest_write.Hold();
        }
      });
  // See CloseDuringDirectClearReturns.
  Defer release_write([&manifest_write]() { manifest_write.Release(); });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_EQ(Status::Code::kIOError,
            db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/1)
                .code());
  const std::vector<uint64_t> quarantined = GetQuarantine();
  ASSERT_EQ(1, quarantined.size());
  const std::string orphan = MakeTableFileName(dbname_, quarantined[0]);
  ASSERT_OK(env_->FileExists(orphan));

  ASSERT_TRUE(manifest_write.WaitUntilHeld());
  manifest_write.Release();
  ASSERT_TRUE(listener->WaitForRecovery());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_TRUE(GetQuarantine().empty());
  EXPECT_TRUE(env_->FileExists(orphan).IsNotFound());
  for (const auto& input : inputs) {
    EXPECT_OK(env_->FileExists(input));
  }

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

// The forced MANIFEST write of DBImpl::ResumeImpl() must report its own
// error, not the older error that io_status() keeps. The test runs this
// sequence:
// 1. A DropColumnFamily() MANIFEST write fails with a non-retryable error,
//    and a good SetOptions() follows (see
//    FailDropColumnFamilyThenSetOptions()).
// 2. A flush's MANIFEST write fails with a retryable error. That is a hard
//    error.
// 3. The recovery writes a new MANIFEST, and that write fails once with a
//    retryable error.
// With automatic set to false, automatic recovery is off, and the test calls
// Resume() twice. The first Resume() fails, and the background error must
// stay a hard error, so the second Resume() recovers. With automatic set to
// true, automatic recovery must retry and recover. If the recovery reported
// the old non-retryable error, the background error would be fatal, and
// neither would recover.
void DBManifestErrorQuarantineTest::CheckRecoveryReportsOwnManifestWriteError(
    bool automatic) {
  auto listener = std::make_shared<QuarantineTestListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  // See LaterManifestErrorQuarantinesItsFiles.
  options.track_and_verify_wals_in_manifest = false;
  options.max_bgerror_resume_count = automatic ? 4 : 0;
  // A short wait between automatic recovery attempts keeps the test fast.
  options.bgerror_resume_retry_interval = 10000;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(Key(2), "val2"));

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  // The flush's MANIFEST write and the first forced MANIFEST write fail.
  std::atomic<int> failures_left{2};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (failures_left.fetch_sub(1) > 0) {
          IOStatus error = IOStatus::IOError("injected retryable error");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  ASSERT_EQ(Status::Code::kIOError, Flush().code());

  if (automatic) {
    std::string end_error;
    ASSERT_TRUE(listener->WaitForRecoveryEnd(&end_error));
    EXPECT_EQ("OK", end_error);
  } else {
    EXPECT_EQ(Status::Severity::kHardError,
              dbfull()->TEST_GetBGError().severity());
    EXPECT_EQ(Status::Code::kIOError, dbfull()->Resume().code());
    EXPECT_EQ(Status::Severity::kHardError,
              dbfull()->TEST_GetBGError().severity());
    ASSERT_OK(dbfull()->Resume());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_LE(failures_left.load(), 0);
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_TRUE(GetQuarantine().empty());
  ASSERT_OK(Put(Key(3), "val3"));

  // The recovery wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, ResumeReportsOwnManifestWriteError) {
  CheckRecoveryReportsOwnManifestWriteError(/*automatic=*/false);
}

TEST_F(DBManifestErrorQuarantineTest,
       AutoRecoveryReportsOwnManifestWriteError) {
  CheckRecoveryReportsOwnManifestWriteError(/*automatic=*/true);
}

// The forced MANIFEST write of a recovery commits in a batch of its own, so
// the failure of another writer cannot become its status. The test runs this
// sequence, with automatic recovery off and paranoid_checks on:
// 1. A flush's MANIFEST write fails with a retryable error. That is a hard
//    error.
// 2. A DropColumnFamily() on another thread holds its MANIFEST write.
// 3. A PromoteL0() on another thread, and then Resume() on a third thread,
//    queue their writers behind it. The forced edit of Resume() would join
//    the batch of PromoteL0().
// 4. The test releases the drop, and the table load of PromoteL0() fails
//    once with Corruption.
// The test checks that PromoteL0() fails with Corruption, that Resume()
// succeeds, and that the reopen has the data. If the forced edit shared the
// batch, Resume() would get the Corruption and set it as a fatal error.
TEST_F(DBManifestErrorQuarantineTest, ForcedManifestWriteCommitsAlone) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 0;
  // See LaterManifestErrorQuarantinesItsFiles.
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  // Two L0 files that do not overlap, so PromoteL0() can move them.
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_OK(Put(Key(3), "val3"));

  std::atomic<bool> fail_flush{true};
  InjectManifestErrorAfterSync(&fail_flush, /*retryable=*/true);
  ThreadHold drop_write;
  std::atomic<bool> hold_drop{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (hold_drop.exchange(false)) {
          drop_write.Hold();
        }
      });
  // queued[i] is set when the i-th writer after the drop is queued.
  TestEvent queued[2];
  std::atomic<int> queued_writers{-1};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        const int index = queued_writers.fetch_add(1);
        if (index >= 0 && index < 2) {
          queued[index].Set();
        }
      });
  std::atomic<bool> fail_load{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        if (fail_load.exchange(false)) {
          *static_cast<Status*>(arg) =
              Status::Corruption("injected table load error");
        }
      });
  // Release the drop on every return, also when an ASSERT fails.
  Defer release([&drop_write]() { drop_write.Release(); });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_EQ(Status::Code::kIOError, Flush().code());
  ASSERT_FALSE(fail_flush.load());
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  hold_drop.store(true);
  Status drop_status;
  port::Thread drop_thread(
      [&]() { drop_status = db_->DropColumnFamily(handles_[1]); });
  ASSERT_TRUE(drop_write.WaitUntilHeld());
  // The drop is queued, so count only the writers after it.
  queued_writers.store(0);
  Status promote_status;
  port::Thread promote_thread([&]() {
    promote_status = experimental::PromoteL0(
        db_.get(), db_->DefaultColumnFamily(), /*target_level=*/2);
  });
  ASSERT_TRUE(queued[0].Wait());
  Status resume_status;
  port::Thread resume_thread([&]() { resume_status = dbfull()->Resume(); });
  ASSERT_TRUE(queued[1].Wait());
  fail_load.store(true);
  drop_write.Release();
  drop_thread.join();
  promote_thread.join();
  resume_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_OK(drop_status);
  EXPECT_FALSE(fail_load.load());
  EXPECT_EQ(Status::Code::kCorruption, promote_status.code());
  EXPECT_OK(resume_status);
  EXPECT_OK(dbfull()->TEST_GetBGError());

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Destroy(options);
}

// The forced MANIFEST write of a direct clear (see
// ErrorHandler::WriteNewManifestBeforeDirectClear()) commits in a batch of its
// own, as the forced write of Resume() does in
// ForcedManifestWriteCommitsAlone. The test runs this sequence:
// 1. PromoteL0() fails its MANIFEST write (see FailPromoteL0()). That leaves
//    an error in io_status() and quarantined files, so the direct clear must
//    write a new MANIFEST.
// 2. A DropColumnFamily() on another thread holds its MANIFEST write.
// 3. A second PromoteL0() on another thread queues its writer behind it.
// 4. A soft compaction NoSpace error is set. The SstFileManager clears it
//    directly, and the forced edit of the direct clear queues behind the
//    PromoteL0(). Without the mark, it would join the batch of the
//    PromoteL0().
// 5. The test releases the drop, and the table load of the PromoteL0() fails
//    once with Corruption.
// The test checks that the PromoteL0() fails with Corruption, that the
// recovery clears the soft error, and that the reopen has the data. If the
// forced edit shared the batch, the direct clear would get the Corruption and
// set it as a MANIFEST write background error. That path reports no recovery
// end, so the listener also ends the wait on that error.
class DirectClearOutcomeListener : public EventListener {
 public:
  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* /*auto_recovery*/) override {
    bg_error.PermitUncheckedError();
  }

  void OnBackgroundError(BackgroundErrorReason reason,
                         Status* /*bg_error*/) override {
    if (reason == BackgroundErrorReason::kManifestWrite) {
      manifest_write_error.store(true);
      outcome.Set();
    }
  }

  void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
    if (info.new_bg_error.ok()) {
      recovered.store(true);
    }
    outcome.Set();
  }

  std::atomic<bool> manifest_write_error{false};
  std::atomic<bool> recovered{false};
  // Set when a recovery ends or a MANIFEST write background error is set.
  TestEvent outcome;
};

TEST_F(DBManifestErrorQuarantineTest, DirectClearManifestWriteCommitsAlone) {
  auto listener = std::make_shared<DirectClearOutcomeListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.listeners.emplace_back(listener);
  // See LaterManifestErrorQuarantinesItsFiles.
  options.track_and_verify_wals_in_manifest = false;
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoL0Files(options));
  CreateColumnFamilies({"pikachu"}, options);
  ASSERT_EQ(1, handles_.size());

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailPromoteL0());
  ThreadHold drop_write;
  std::atomic<bool> hold_drop{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestStart", [&](void*) {
        if (hold_drop.exchange(false)) {
          drop_write.Hold();
        }
      });
  // queued[i] is set when the i-th writer after the drop is queued.
  TestEvent queued[2];
  std::atomic<int> queued_writers{-1};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:BeforeWriterWaiting", [&](void*) {
        const int index = queued_writers.fetch_add(1);
        if (index >= 0 && index < 2) {
          queued[index].Set();
        }
      });
  std::atomic<bool> fail_load{false};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionBuilder::Rep::LoadTableHandlers::AfterFindTable", [&](void* arg) {
        if (fail_load.exchange(false)) {
          *static_cast<Status*>(arg) =
              Status::Corruption("injected table load error");
        }
      });
  // Release the drop on every return, also when an ASSERT fails.
  Defer release([&drop_write]() { drop_write.Release(); });

  hold_drop.store(true);
  Status drop_status;
  port::Thread drop_thread(
      [&]() { drop_status = db_->DropColumnFamily(handles_.back()); });
  ASSERT_TRUE(drop_write.WaitUntilHeld());
  // The drop is queued, so count only the writers after it.
  queued_writers.store(0);
  Status promote_status;
  port::Thread promote_thread([&]() {
    promote_status = experimental::PromoteL0(
        db_.get(), db_->DefaultColumnFamily(), /*target_level=*/2);
  });
  ASSERT_TRUE(queued[0].Wait());
  dbfull()->TEST_SetBGError(IOStatus::NoSpace("injected compaction error"),
                            BackgroundErrorReason::kCompaction);
  ASSERT_TRUE(queued[1].Wait());
  fail_load.store(true);
  drop_write.Release();
  drop_thread.join();
  promote_thread.join();
  ASSERT_TRUE(listener->outcome.Wait());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_OK(drop_status);
  EXPECT_FALSE(fail_load.load());
  EXPECT_EQ(Status::Code::kCorruption, promote_status.code());
  EXPECT_FALSE(listener->manifest_write_error.load());
  EXPECT_TRUE(listener->recovered.load());
  EXPECT_OK(dbfull()->TEST_GetBGError());
  EXPECT_TRUE(GetQuarantine().empty());
  ASSERT_OK(Put(Key(3), "val3"));

  ReopenAndCheckTwoL0FilesData(options);
}

// Each failed MANIFEST write quarantines the files of its batch, and a retry
// can quarantine the same file again. The test fails a flush's MANIFEST write
// with a retryable error, with automatic recovery off. Then it calls Resume()
// three times. The forced MANIFEST write of each call starts a new MANIFEST,
// renames CURRENT to it, and then gets an error, as a failed directory sync
// would. A failed batch never installs its new MANIFEST, so each of these
// writes quarantines the same old MANIFEST. The test checks that the old
// MANIFEST number is in the quarantine once and that no number is there twice.
// Then a fourth Resume() recovers and empties the quarantine.
TEST_F(DBManifestErrorQuarantineTest, RetriesQuarantineEachFileOnce) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(2), "val2"));
  const uint64_t old_manifest = dbfull()->TEST_Current_Manifest_FileNo();

  IOStatus error = IOStatus::IOError("injected retryable error");
  error.SetRetryable(true);
  std::atomic<bool> fail_flush{true};
  InjectManifestErrorAfterSync(&fail_flush, error);
  // Each forced MANIFEST write fails after CURRENT was renamed to its new
  // MANIFEST. A batch quarantines the old MANIFEST only at that step.
  std::atomic<int> current_failures_left{3};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSetCurrentFile", [&](void* arg) {
        if (current_failures_left.fetch_sub(1) > 0) {
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(Status::Code::kIOError, Flush().code());
  ASSERT_FALSE(fail_flush.load());
  for (int i = 0; i < 3; ++i) {
    ASSERT_EQ(Status::Code::kIOError, dbfull()->Resume().code());
  }
  ASSERT_EQ(0, current_failures_left.load());
  const std::vector<uint64_t> quarantined = GetQuarantine();
  EXPECT_EQ(1,
            std::count(quarantined.begin(), quarantined.end(), old_manifest));
  const std::set<uint64_t> unique(quarantined.begin(), quarantined.end());
  EXPECT_EQ(unique.size(), quarantined.size());

  ASSERT_OK(dbfull()->Resume());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_TRUE(GetQuarantine().empty());
  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

// A compaction whose own commit fails on MANIFEST I/O must report the error
// of that commit, not the older error that io_status() keeps. The test leaves
// an old non-retryable MANIFEST write error in io_status(), with no
// background error, and a SetOptions() call after it. Then the MANIFEST write
// of a compaction commit fails with a retryable error, with automatic
// recovery off. The compaction runs through CompactRange(), or through
// CompactFiles() when compact_files is true. The test checks that the
// background error is a hard error, that Resume() succeeds, and that the
// reopen has the data. If the compaction reported the old error, the
// background error would be fatal, and Resume() would fail.
void DBManifestErrorQuarantineTest::CheckCompactionCommitReportsOwnError(
    bool compact_files) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.max_bgerror_resume_count = 0;
  // See LaterManifestErrorQuarantinesItsFiles.
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  // The two L0 files overlap, so the compaction is not a trivial move.
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Put(Key(2), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  std::vector<std::string> inputs;
  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  for (const auto& file : live_files) {
    inputs.push_back(file.directory + "/" + file.relative_filename);
  }
  ASSERT_EQ(2, inputs.size());

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
  Status s;
  if (compact_files) {
    s = db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/1);
  } else {
    s = db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(fail_manifest.load());
  EXPECT_EQ(Status::Code::kIOError, s.code());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  ASSERT_OK(dbfull()->Resume());
  EXPECT_TRUE(GetQuarantine().empty());
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  EXPECT_EQ(0, NumTableFilesAtLevel(0));

  // Resume() wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, CompactRangeCommitReportsOwnError) {
  CheckCompactionCommitReportsOwnError(/*compact_files=*/false);
}

TEST_F(DBManifestErrorQuarantineTest, CompactFilesCommitReportsOwnError) {
  CheckCompactionCommitReportsOwnError(/*compact_files=*/true);
}

// A trivial move, a FIFO deletion compaction and a FIFO trivial copy commit in
// DBImpl::BackgroundCompaction() without a CompactionJob. Like the regular
// compaction in CheckCompactionCommitReportsOwnError(), each must report the
// error of its own commit, not the older error that io_status() keeps. The
// test leaves an old MANIFEST write error `old_error` in io_status(), with no
// background error, and a SetOptions() call after it. Then the MANIFEST write
// of the compaction commit on `path` fails with a retryable error, with
// automatic recovery off. The test checks that the background error is a hard
// error and that Resume() succeeds and writes a new MANIFEST. If the commit
// reported the old error, the background error would be fatal, and Resume()
// would fail. Resume() must also write a new MANIFEST when `old_error` is not
// an IOError: otherwise its recovery flush fails on the old error.
void DBManifestErrorQuarantineTest::CheckCommitWithoutJobReportsOwnError(
    CommitWithoutJob path, const IOStatus& old_error) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  // See LaterManifestErrorQuarantinesItsFiles.
  options.track_and_verify_wals_in_manifest = false;
  // The sync point where the compaction on `path` starts, before its commit.
  const char* start_point = nullptr;
  switch (path) {
    case CommitWithoutJob::kTrivialMove:
      options.disable_auto_compactions = true;
      start_point = "DBImpl::BackgroundCompaction:TrivialMove";
      break;
    case CommitWithoutJob::kFIFODeletion:
      options.compaction_style = kCompactionStyleFIFO;
      options.num_levels = 1;
      // FIFO compaction needs all files open.
      options.max_open_files = -1;
      options.disable_auto_compactions = true;
      // Two files of any size are more than this limit, so a manual compaction
      // deletes the older file.
      options.compaction_options_fifo.max_table_files_size = 1;
      start_point = "DBImpl::BackgroundCompaction:BeforeCompaction";
      break;
    case CommitWithoutJob::kTrivialCopy:
      options.compaction_style = kCompactionStyleFIFO;
      options.num_levels = 1;
      // FIFO compaction needs all files open.
      options.max_open_files = -1;
      options.compaction_options_fifo.file_temperature_age_thresholds = {
          {Temperature::kCold, 1000}};
      options.compaction_options_fifo.max_table_files_size = 100000000;
      options.compaction_options_fifo
          .allow_trivial_copy_when_change_temperature = true;
      env_->SetMockSleep();
      start_point = "DBImpl::BackgroundCompaction:TriviaCopyBeforeCompaction";
      break;
  }
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  if (path == CommitWithoutJob::kFIFODeletion) {
    ASSERT_OK(Put(Key(2), "val2"));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  std::atomic<bool> started{false};
  SyncPoint::GetInstance()->SetCallBack(start_point,
                                        [&](void*) { started.store(true); });
  if (path == CommitWithoutJob::kTrivialCopy) {
    // The flush below writes a new MANIFEST, which would clear the old error.
    // So the copy waits before it copies its file until the old error is
    // there.
    SyncPoint::GetInstance()->LoadDependency(
        {{"CommitWithoutJob:OldErrorReady",
          "DBImpl::CopyTrivialCompactionFiles:BeforeCopyFile"}});
  }
  SyncPoint::GetInstance()->EnableProcessing();
  if (path == CommitWithoutJob::kTrivialCopy) {
    // The first file becomes old enough to be copied cold. The flush of the
    // second file schedules the copy.
    env_->MockSleepForSeconds(1200);
    ASSERT_OK(Put(Key(2), "val2"));
    ASSERT_OK(Flush());
  }
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions(old_error));
  // Nothing else writes the MANIFEST before the commit on `path`.
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
  Status s;
  if (path == CommitWithoutJob::kTrivialCopy) {
    TEST_SYNC_POINT("CommitWithoutJob:OldErrorReady");
    s = dbfull()->TEST_WaitForCompact();
  } else {
    s = db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(started.load());
  ASSERT_FALSE(fail_manifest.load());
  EXPECT_EQ(Status::Code::kIOError, s.code());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  std::string current_before;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_before));
  ASSERT_OK(dbfull()->Resume());
  // Resume() wrote a new MANIFEST, and CURRENT names it.
  std::string current_after;
  ASSERT_OK(ReadFileToString(env_, CurrentFileName(dbname_), &current_after));
  EXPECT_NE(current_before, current_after);
  EXPECT_TRUE(GetQuarantine().empty());
  EXPECT_EQ("val1", Get(Key(1)));
  if (path == CommitWithoutJob::kTrivialCopy) {
    EXPECT_EQ("val2", Get(Key(2)));
  }
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());

  // Resume() wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, TrivialMoveCommitReportsOwnError) {
  CheckCommitWithoutJobReportsOwnError(CommitWithoutJob::kTrivialMove,
                                       NonRetryableManifestError());
}

TEST_F(DBManifestErrorQuarantineTest, FIFODeletionCommitReportsOwnError) {
  CheckCommitWithoutJobReportsOwnError(CommitWithoutJob::kFIFODeletion,
                                       NonRetryableManifestError());
}

TEST_F(DBManifestErrorQuarantineTest, TrivialCopyCommitReportsOwnError) {
  CheckCommitWithoutJobReportsOwnError(CommitWithoutJob::kTrivialCopy,
                                       NonRetryableManifestError());
}

TEST_F(DBManifestErrorQuarantineTest,
       TrivialMoveCommitAfterOldCorruptionResumes) {
  CheckCommitWithoutJobReportsOwnError(
      CommitWithoutJob::kTrivialMove,
      IOStatus::Corruption("injected old MANIFEST corruption"));
}

// A call that writes the MANIFEST and is not a flush or compaction must report
// the error of its own failed MANIFEST write, not the older error that
// io_status() keeps. The test leaves an old non-retryable MANIFEST write error
// in io_status(), with no background error, from a failed DropColumnFamily().
// Then the MANIFEST write of `writer` fails with a retryable error, with
// automatic recovery off. The test checks that the background error is a hard
// error and that Resume() succeeds. If the call reported the old error, the
// background error would be fatal, and Resume() would fail.
void DBManifestErrorQuarantineTest::CheckManifestWriterReportsOwnError(
    ManifestWriter writer) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  // Only the calls under test write the MANIFEST between the two errors.
  options.disable_auto_compactions = true;
  options.track_and_verify_wals_in_manifest =
      writer == ManifestWriter::kSyncWAL ||
      writer == ManifestWriter::kSyncWrite;
  options.track_options_file_number_in_manifest =
      writer == ManifestWriter::kSetOptions;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  const std::string sst_file = dbname_ + "_manifest_writer.sst";
  if (writer == ManifestWriter::kIngestion) {
    SstFileWriter sst_writer(EnvOptions(), options);
    ASSERT_OK(sst_writer.Open(sst_file));
    ASSERT_OK(sst_writer.Put(Key(5), "val5"));
    ASSERT_OK(sst_writer.Finish());
  }
  if (writer == ManifestWriter::kSyncWAL ||
      writer == ManifestWriter::kSyncWrite) {
    // The WAL sync records only inactive WALs in the MANIFEST. Make the WAL
    // that holds Key(2) inactive without a flush.
    ASSERT_OK(Put(Key(2), "val2"));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  }

  // A DropColumnFamily() MANIFEST write fails with a non-retryable error. It
  // sets no background error, and nothing writes a new MANIFEST after it.
  auto fail_drop_column_family = [&]() {
    std::atomic<bool> fail_drop{true};
    InjectManifestErrorAfterSync(&fail_drop, /*retryable=*/false);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    ASSERT_FALSE(fail_drop.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
  };
  std::atomic<bool> fail_manifest{true};
  Status s;
  if (writer == ManifestWriter::kIngestion) {
    // The ingestion first writes the MANIFEST to reserve its file numbers.
    // That write starts a new MANIFEST and would clear the old error, so the
    // ingestion waits before its commit until the old error is there.
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBImpl::IngestExternalFiles:BeforeJobsRun:0",
          "ManifestWriter:IngestionWaits"},
         {"ManifestWriter:OldErrorReady",
          "DBImpl::IngestExternalFiles:BeforeJobsRun:1"}});
    SyncPoint::GetInstance()->EnableProcessing();
    port::Thread ingestion([&]() {
      s = db_->IngestExternalFile({sst_file}, IngestExternalFileOptions());
    });
    TEST_SYNC_POINT("ManifestWriter:IngestionWaits");
    // Not ASSERT: the ingestion thread must still be released and joined.
    EXPECT_NO_FATAL_FAILURE(fail_drop_column_family());
    InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
    TEST_SYNC_POINT("ManifestWriter:OldErrorReady");
    ingestion.join();
  } else {
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_NO_FATAL_FAILURE(fail_drop_column_family());
    InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
    switch (writer) {
      case ManifestWriter::kSyncWAL:
        s = db_->SyncWAL();
        break;
      case ManifestWriter::kSyncWrite: {
        WriteOptions write_options;
        write_options.sync = true;
        s = db_->Put(write_options, Key(3), "val3");
        break;
      }
      case ManifestWriter::kSetOptions:
        s = db_->SetOptions({{"level0_file_num_compaction_trigger", "20"}});
        break;
      case ManifestWriter::kIngestion:
        break;
    }
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(fail_manifest.load());
  EXPECT_EQ(Status::Code::kIOError, s.code());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  ASSERT_OK(dbfull()->Resume());
  EXPECT_TRUE(GetQuarantine().empty());
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());

  // Resume() wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. So the column family still exists.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
  if (writer == ManifestWriter::kIngestion) {
    EXPECT_OK(env_->DeleteFile(sst_file));
  }
}

// A MANIFEST write can fail with a code other than IOError, for example a
// Corruption from a checksum check of the write. The record may be on disk, so
// the outcome is unknown, and the DB must stop with the error of that write.
// The test leaves an old non-retryable IOError in io_status() from a failed
// DropColumnFamily(), with no background error. Then the MANIFEST write of
// SetOptions() with OPTIONS file number tracking fails with a Corruption. The
// background error must be that Corruption, not the old error.
TEST_F(DBManifestErrorQuarantineTest, SetOptionsReportsOwnNonIOManifestError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  options.disable_auto_compactions = true;
  options.track_options_file_number_in_manifest = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  SyncPoint::GetInstance()->EnableProcessing();
  {
    std::atomic<bool> fail_drop{true};
    InjectManifestErrorAfterSync(&fail_drop, /*retryable=*/false);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    ASSERT_FALSE(fail_drop.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(
      &fail_manifest, IOStatus::Corruption("injected MANIFEST corruption"));
  Status s = db_->SetOptions({{"level0_file_num_compaction_trigger", "20"}});
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(fail_manifest.load());
  EXPECT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kCorruption, bg_error.code()) << bg_error.ToString();
  EXPECT_GE(bg_error.severity(), Status::Severity::kFatalError);
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, SyncWALReportsOwnManifestError) {
  CheckManifestWriterReportsOwnError(ManifestWriter::kSyncWAL);
}

TEST_F(DBManifestErrorQuarantineTest, SyncWriteReportsOwnManifestError) {
  CheckManifestWriterReportsOwnError(ManifestWriter::kSyncWrite);
}

TEST_F(DBManifestErrorQuarantineTest, SetOptionsReportsOwnManifestError) {
  CheckManifestWriterReportsOwnError(ManifestWriter::kSetOptions);
}

TEST_F(DBManifestErrorQuarantineTest, IngestionReportsOwnManifestError) {
  CheckManifestWriterReportsOwnError(ManifestWriter::kIngestion);
}

void DBManifestErrorQuarantineTest::PrepareWALDeletionAtNextSwitch(
    const std::function<void()>& before_last_write) {
  ASSERT_OK(Put(2, Key(9), "val9"));
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(db_->DropColumnFamily(handles_[2]));
  before_last_write();
  ASSERT_OK(Put(Key(2), "val2"));
}

// The MANIFEST record of the WALs that are no longer needed, written by a
// memtable switch, must report the error of its own failed MANIFEST write. The
// test leaves an old non-retryable MANIFEST write error in io_status(), with
// no background error, from a failed DropColumnFamily(). Then the record of
// the next switch fails with a retryable error. The switch is called directly,
// so no other MANIFEST writer runs.
TEST_F(DBManifestErrorQuarantineTest, SwitchMemtableReportsOwnManifestError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  options.disable_auto_compactions = true;
  options.track_and_verify_wals_in_manifest = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu", "third"}, options);

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(PrepareWALDeletionAtNextSwitch([&]() {
    std::atomic<bool> fail_drop{true};
    InjectManifestErrorAfterSync(&fail_drop, /*retryable=*/false);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    ASSERT_FALSE(fail_drop.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
  }));

  // The switch writes only the WAL record to the MANIFEST, so the injected
  // error hits that record.
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
  Status s = dbfull()->TEST_SwitchMemtable();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(fail_manifest.load());
  EXPECT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code()) << bg_error.ToString();
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  ASSERT_OK(dbfull()->Resume());
  EXPECT_TRUE(GetQuarantine().empty());
  ASSERT_OK(Put(Key(3), "val3"));
  ASSERT_OK(Flush());

  // Resume() wrote a new MANIFEST from the in-memory state, in which the
  // failed drop did not happen. The successful drop is in it.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("val3", Get(Key(3)));
  Close();
  Destroy(options);
}

// A memtable switch marks the active memtable immutable before it writes the
// WAL record to the MANIFEST, and it does not replace the memtable if that
// commit fails. So the DB must stop also when the commit fails before any
// MANIFEST I/O, which marks no edit. The test replaces the returned status of
// the commit with a Corruption, as a commit that failed before its MANIFEST
// write would return. The edit itself is written and applied, so the test
// checks only the background error, that writes fail, and the reopen.
TEST_F(DBManifestErrorQuarantineTest,
       SwitchMemtableCommitFailureBeforeManifestWriteStopsWrites) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  options.disable_auto_compactions = true;
  options.track_and_verify_wals_in_manifest = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu", "third"}, options);
  ASSERT_NO_FATAL_FAILURE(PrepareWALDeletionAtNextSwitch([]() {}));

  std::atomic<int> commits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:AfterWALDeletionCommit", [&](void* arg) {
        commits.fetch_add(1);
        *static_cast<Status*>(arg) =
            Status::Corruption("injected failure before the MANIFEST write");
      });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = dbfull()->TEST_SwitchMemtable();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ(1, commits.load());
  EXPECT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kCorruption, bg_error.code()) << bg_error.ToString();
  EXPECT_GE(bg_error.severity(), Status::Severity::kHardError);
  EXPECT_EQ(Status::Code::kCorruption, Put(Key(3), "val3").code());

  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("NOT_FOUND", Get(Key(3)));
  Close();
  Destroy(options);
}

// An atomic flush that is building its files when another call stops the DB
// must not report the saved MANIFEST error as a new background error. The
// test starts an atomic flush and holds it after it built its first file. The
// flush has written the MANIFEST before (for the synced WALs), so a failed
// DropColumnFamily() after that leaves an old non-retryable MANIFEST write
// error in io_status(). Then SetOptions() fails its MANIFEST write with a
// retryable error, which stops the DB with a hard error. The flush then finds
// the saved error and the stopped DB, and gives up. The background error must
// stay the hard error, and Resume() must flush the data again.
TEST_F(DBManifestErrorQuarantineTest,
       AtomicFlushDoesNotReportSavedManifestErrorOfStoppedDB) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  options.disable_auto_compactions = true;
  options.atomic_flush = true;
  options.track_options_file_number_in_manifest = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu", "third"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  // The flush stops after it built its first file, with the DB mutex
  // released.
  SyncPoint::GetInstance()->LoadDependency(
      {{"FlushJob::Start", "AtomicFlushSavedError:FlushStarted"},
       {"AtomicFlushSavedError:DBStopped", "FlushJob::WriteLevel0Table"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Put(2, Key(2), "third2"));
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options, {handles_[0], handles_[2]}));
  TEST_SYNC_POINT("AtomicFlushSavedError:FlushStarted");
  {
    std::atomic<bool> fail_drop{true};
    InjectManifestErrorAfterSync(&fail_drop, /*retryable=*/false);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    // Not ASSERT: the flush must still be released.
    EXPECT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    EXPECT_FALSE(fail_drop.load());
  }
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(&fail_manifest, /*retryable=*/true);
  EXPECT_EQ(
      Status::Code::kIOError,
      db_->SetOptions({{"level0_file_num_compaction_trigger", "20"}}).code());
  EXPECT_FALSE(fail_manifest.load());
  TEST_SYNC_POINT("AtomicFlushSavedError:DBStopped");
  // Returns the background error after the flush ended.
  Status bg_error = dbfull()->TEST_WaitForBackgroundWork();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code()) << bg_error.ToString();
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  // The flush rolled back its memtables, and the recovery flush writes them.
  ASSERT_OK(dbfull()->Resume());
  EXPECT_TRUE(GetQuarantine().empty());
  std::string num_imm;
  for (int cf : {0, 2}) {
    ASSERT_TRUE(db_->GetProperty(handles_[cf],
                                 "rocksdb.num-immutable-mem-table", &num_imm));
    EXPECT_EQ("0", num_imm);
  }
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("third2", Get(2, Key(2)));

  Close();
  ASSERT_OK(TryReopenWithColumnFamilies(
      {kDefaultColumnFamilyName, "pikachu", "third"}, options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  EXPECT_EQ("third2", Get(2, Key(2)));
  Close();
  Destroy(options);
}

// A MANIFEST write of another call can fail while the recovery flush of
// Resume() builds its files. The flush then finds the new saved error in
// io_status() and the stopped DB, and gives up. It must not report that error
// as a new background error, which could make the hard error fatal. But
// Resume() waits for the flush, so the flush must give the error to the
// recovery, and Resume() must fail instead of waiting forever. The test stops
// the DB with a retryable MANIFEST error of SetOptions(), runs Resume() on
// another thread, and holds its recovery flush after it built its first file.
// Then a DropColumnFamily() fails on a non-retryable MANIFEST write error. A
// second Resume() must then succeed and keep the data.
TEST_F(DBManifestErrorQuarantineTest,
       ManifestErrorDuringRecoveryFlushFailsResume) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 0;
  options.disable_auto_compactions = true;
  options.track_options_file_number_in_manifest = true;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  ASSERT_OK(Put(Key(2), "val2"));

  // The two injected errors have different messages, so the test can tell
  // which one Resume() returns.
  IOStatus set_options_error =
      IOStatus::IOError("injected SetOptions() MANIFEST error");
  set_options_error.SetRetryable(true);
  IOStatus drop_error =
      IOStatus::IOError("injected DropColumnFamily() MANIFEST error");
  drop_error.SetRetryable(false);

  SyncPoint::GetInstance()->EnableProcessing();
  {
    std::atomic<bool> fail_manifest{true};
    InjectManifestErrorAfterSync(&fail_manifest, set_options_error);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    ASSERT_EQ(
        Status::Code::kIOError,
        db_->SetOptions({{"level0_file_num_compaction_trigger", "20"}}).code());
    ASSERT_FALSE(fail_manifest.load());
  }
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  // The recovery flush is the only flush. It stops after it built its first
  // file, with the DB mutex released.
  SyncPoint::GetInstance()->LoadDependency(
      {{"FlushJob::Start", "RecoveryFlushManifestError:FlushStarted"},
       {"RecoveryFlushManifestError:DropFailed",
        "FlushJob::WriteLevel0Table"}});
  TestEvent resumed;
  Status resume_status;
  port::Thread resume_thread([&]() {
    resume_status = db_->Resume();
    resumed.Set();
  });
  TEST_SYNC_POINT("RecoveryFlushManifestError:FlushStarted");
  {
    std::atomic<bool> fail_drop{true};
    InjectManifestErrorAfterSync(&fail_drop, drop_error);
    Defer clear_callback([]() {
      SyncPoint::GetInstance()->ClearCallBack(
          "VersionSet::ProcessManifestWrites:AfterSyncManifest");
    });
    // Not ASSERT: the recovery flush must still be released.
    EXPECT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    EXPECT_FALSE(fail_drop.load());
  }
  TEST_SYNC_POINT("RecoveryFlushManifestError:DropFailed");
  const bool resumed_in_time = resumed.Wait();
  if (!resumed_in_time) {
    // Let the waiting Resume() return, so the test fails instead of hanging.
    CancelAllBackgroundWork(db_.get(), /*wait=*/false);
    dbfull()->TEST_SignalAllBgCv();
  }
  resume_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(resumed_in_time) << "Resume() waited for the recovery flush";

  // Resume() failed with the error of the failed drop. The background error
  // is still the hard error of SetOptions().
  EXPECT_EQ(Status(drop_error).ToString(), resume_status.ToString());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status(set_options_error).ToString(), bg_error.ToString());
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());

  // The next Resume() writes a new MANIFEST, and its recovery flush writes the
  // memtables that the first one rolled back.
  ASSERT_OK(dbfull()->Resume());
  EXPECT_TRUE(GetQuarantine().empty());
  std::string num_imm;
  ASSERT_TRUE(db_->GetProperty("rocksdb.num-immutable-mem-table", &num_imm));
  EXPECT_EQ("0", num_imm);
  EXPECT_EQ("val2", Get(Key(2)));

  // The new MANIFEST comes from the in-memory state, in which the failed drop
  // did not happen.
  Close();
  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        options));
  EXPECT_EQ("val1", Get(Key(1)));
  EXPECT_EQ("val2", Get(Key(2)));
  Close();
  Destroy(options);
}

// Counts the background errors and the automatic recoveries of a DB, and lets
// a test wait until a recovery ends.
class RecoveryCountingListener : public EventListener {
 public:
  void OnBackgroundError(BackgroundErrorReason /*reason*/,
                         Status* /*bg_error*/) override {
    background_errors_.fetch_add(1);
  }
  void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                            bool* /*auto_recovery*/) override {
    bg_error.PermitUncheckedError();
    recoveries_.fetch_add(1);
  }
  void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
    if (info.new_bg_error.ok()) {
      recovered_.Set();
    }
  }
  int background_errors() const { return background_errors_.load(); }
  int recoveries() const { return recoveries_.load(); }
  // Returns false if no recovery succeeded before TestEvent::kTimeoutMicros.
  bool WaitForRecovery() { return recovered_.Wait(); }

 private:
  std::atomic<int> background_errors_{0};
  std::atomic<int> recoveries_{0};
  TestEvent recovered_;
};

// DB::Open() of a new DB with seqno-to-time tracking reserves the first
// sequence numbers and records them in the MANIFEST
// (DBImpl::PrepopulateSeqnoToTimeMapping()). This opens a new DB with
// `options` and the column families `cf_names` (with the default column
// family first), and that MANIFEST write fails with `error` after its record
// is synced. If `later_error` is not OK, the next MANIFEST write of the open
// fails with it too. *open_status gets the status of the open, and db_ and
// handles_ the DB if the open succeeded.
// The open runs on another thread. If it does not return before
// TestEvent::kTimeoutMicros, the test process ends: the stuck open uses this
// fixture, so the test can neither go on nor leave that thread running.
void DBManifestErrorQuarantineTest::OpenWithFailedSeqnoTimeCommit(
    const Options& options, const std::vector<std::string>& cf_names,
    const IOStatus& error, const IOStatus& later_error, Status* open_status) {
  Close();
  Destroy(options);
  EXPECT_FALSE(error.ok());
  const bool has_later_error = !later_error.ok();
  // The number of failed MANIFEST writes, counted from the commit of the
  // first sequence numbers.
  std::atomic<int> failed_writes{0};
  std::atomic<bool> armed{false};
  std::atomic<int> commits{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::PrepopulateSeqnoToTimeMapping:BeforeCommit", [&](void*) {
        commits.fetch_add(1);
        armed.store(true);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (!armed.load()) {
          return;
        }
        const int failed = failed_writes.fetch_add(1);
        if (failed == 0) {
          *static_cast<IOStatus*>(arg) = error;
        } else if (failed == 1 && has_later_error) {
          *static_cast<IOStatus*>(arg) = later_error;
        }
      });
  // The callbacks point to this stack frame, so also remove them when an
  // ASSERT returns early.
  Defer clear_callbacks([]() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  std::vector<ColumnFamilyDescriptor> cfs;
  cfs.reserve(cf_names.size());
  for (const std::string& name : cf_names) {
    cfs.emplace_back(name, options);
  }
  TestEvent opened;
  Status status;
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<DB> db;
  port::Thread open_thread([&]() {
    status = DB::Open(options, dbname_, cfs, &handles, &db);
    opened.Set();
  });
  if (!opened.Wait()) {
    fprintf(stderr, "DB::Open() did not return in time\n");
    std::abort();
  }
  open_thread.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(1, commits.load());
  EXPECT_LE(1, failed_writes.load());
  db_ = std::move(db);
  handles_ = handles;
  *open_status = status;
}

// A retryable MANIFEST write error of the reservation lets the open succeed.
// The open reports the error after its last step that can fail, so the DB is
// stopped with a hard error when the open returns, and the automatic recovery
// runs on the opened DB. The reservation stays in memory, and the first flush
// makes it durable, because the flushed file has larger sequence numbers.
TEST_F(DBManifestErrorQuarantineTest,
       OpenRecoversFromRetryableSeqnoTimeCommitError) {
  auto listener = std::make_shared<RecoveryCountingListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.preserve_internal_time_seconds = 10000;
  options.max_bgerror_resume_count = 100;
  options.bgerror_resume_retry_interval = 1000;  // 1 ms
  options.listeners.emplace_back(listener);
  IOStatus error = IOStatus::IOError("injected MANIFEST error");
  error.SetRetryable(true);
  Status s;
  ASSERT_NO_FATAL_FAILURE(OpenWithFailedSeqnoTimeCommit(
      options, {kDefaultColumnFamilyName}, error, IOStatus::OK(), &s));
  ASSERT_OK(s);
  EXPECT_EQ(1, listener->background_errors());
  ASSERT_TRUE(listener->WaitForRecovery());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  EXPECT_EQ(kMaxSeqnoTimePairsPerSST, db_->GetLatestSequenceNumber());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());

  Close();
  ASSERT_OK(TryReopen(options));
  EXPECT_EQ(kMaxSeqnoTimePairsPerSST + 1, db_->GetLatestSequenceNumber());
  EXPECT_EQ("val1", Get(Key(1)));
  Close();
  Destroy(options);
}

// With automatic recovery off, a retryable MANIFEST write error of the
// reservation also lets the open succeed, with writes stopped until
// DB::Resume().
TEST_F(DBManifestErrorQuarantineTest,
       OpenWithRetryableSeqnoTimeCommitErrorWaitsForResume) {
  auto listener = std::make_shared<RecoveryCountingListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.preserve_internal_time_seconds = 10000;
  options.max_bgerror_resume_count = 0;
  options.listeners.emplace_back(listener);
  IOStatus error = IOStatus::IOError("injected MANIFEST error");
  error.SetRetryable(true);
  Status s;
  ASSERT_NO_FATAL_FAILURE(OpenWithFailedSeqnoTimeCommit(
      options, {kDefaultColumnFamilyName}, error, IOStatus::OK(), &s));
  ASSERT_OK(s);
  EXPECT_EQ(1, listener->background_errors());
  EXPECT_EQ(0, listener->recoveries());
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kIOError, bg_error.code()) << bg_error.ToString();
  EXPECT_EQ(Status::Severity::kHardError, bg_error.severity());
  EXPECT_EQ(Status::Code::kIOError, Put(Key(1), "val1").code());

  ASSERT_OK(dbfull()->Resume());
  ASSERT_OK(Put(Key(1), "val1"));
  EXPECT_EQ("val1", Get(Key(1)));
  Close();
  Destroy(options);
}

// A NoSpace MANIFEST write error of the reservation is a hard error, which the
// SstFileManager recovers once there is free space. The open succeeds, and the
// recovery runs on the opened DB.
TEST_F(DBManifestErrorQuarantineTest, OpenRecoversFromNoSpaceSeqnoTimeCommit) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }
  auto listener = std::make_shared<RecoveryCountingListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.preserve_internal_time_seconds = 10000;
  options.sst_file_manager.reset(NewSstFileManager(fault_env_.get()));
  options.listeners.emplace_back(listener);
  Status s;
  ASSERT_NO_FATAL_FAILURE(OpenWithFailedSeqnoTimeCommit(
      options, {kDefaultColumnFamilyName},
      IOStatus::NoSpace("injected NoSpace"), IOStatus::OK(), &s));
  ASSERT_OK(s);
  EXPECT_EQ(1, listener->background_errors());
  ASSERT_TRUE(listener->WaitForRecovery());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(Put(Key(1), "val1"));
  EXPECT_EQ("val1", Get(Key(1)));
  Close();
  Destroy(options);
}

// A retryable MANIFEST write error of the reservation does not start a
// recovery while the open can still fail. Here the open fails later, when it
// creates a missing column family, and throws the instance away. No listener
// gets a background error or a recovery, and the open returns.
TEST_F(DBManifestErrorQuarantineTest,
       OpenFailingAfterRetryableSeqnoTimeCommitErrorStartsNoRecovery) {
  auto listener = std::make_shared<RecoveryCountingListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.preserve_internal_time_seconds = 10000;
  options.max_bgerror_resume_count = 100;
  options.listeners.emplace_back(listener);
  IOStatus error = IOStatus::IOError("injected MANIFEST error");
  error.SetRetryable(true);
  IOStatus later_error = IOStatus::IOError("injected column family error");
  later_error.SetRetryable(false);
  Status s;
  ASSERT_NO_FATAL_FAILURE(OpenWithFailedSeqnoTimeCommit(
      options, {kDefaultColumnFamilyName, "pikachu"}, error, later_error, &s));
  EXPECT_EQ(Status::Code::kIOError, s.code()) << s.ToString();
  EXPECT_NE(std::string::npos, s.ToString().find("injected column family"))
      << s.ToString();
  EXPECT_EQ(nullptr, db_.get());
  EXPECT_EQ(0, listener->background_errors());
  EXPECT_EQ(0, listener->recoveries());
}

// An error of the reservation that no recovery can clear makes the open fail
// with it. The open sets no background error and starts no recovery on the
// instance that it throws away, also with automatic recovery on. A later open
// finds the DB that the failed open left, and succeeds without the reservation
// (see DBImpl::PrepopulateSeqnoToTimeMapping()).
TEST_F(DBManifestErrorQuarantineTest, OpenFailsWhenSeqnoTimeCommitFails) {
  auto listener = std::make_shared<RecoveryCountingListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.preserve_internal_time_seconds = 10000;
  options.max_bgerror_resume_count = 100;
  options.listeners.emplace_back(listener);
  Status s;
  ASSERT_NO_FATAL_FAILURE(OpenWithFailedSeqnoTimeCommit(
      options, {kDefaultColumnFamilyName},
      IOStatus::Corruption("injected MANIFEST corruption"), IOStatus::OK(),
      &s));
  EXPECT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  EXPECT_EQ(nullptr, db_.get());
  EXPECT_EQ(0, listener->background_errors());
  EXPECT_EQ(0, listener->recoveries());

  ASSERT_OK(TryReopen(options));
  ASSERT_OK(Put(Key(1), "val1"));
  EXPECT_EQ("val1", Get(Key(1)));
  Close();
  Destroy(options);
}

// A MANIFEST write can fail with a code other than IOError, for example a
// Corruption from a checksum check of the write. The record may be on disk, so
// the outcome of the commit is unknown, and the DB must stop. With
// paranoid_checks off, a Corruption reported as a compaction error sets no
// background error, so a compaction commit must report it as a MANIFEST write
// error. The commit runs as a trivial move, or as a regular compaction when
// trivial_move is false. The compaction runs in DB::CompactFiles() when
// compact_files is true, and in a background job of DB::CompactRange()
// otherwise.
void DBManifestErrorQuarantineTest::CheckCompactionCommitReportsNonIOError(
    bool trivial_move, bool compact_files) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.paranoid_checks = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Flush());
  if (!trivial_move) {
    // A second file that overlaps the first, so the compaction is not a
    // trivial move.
    ASSERT_OK(Put(Key(1), "val1"));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());
  std::vector<std::string> l0_files;
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  for (const SstFileMetaData& file : meta.levels[0].files) {
    l0_files.push_back(file.name);
  }
  ASSERT_EQ(trivial_move ? 1U : 2U, l0_files.size());

  // Whether CompactFiles() committed the compaction as a trivial move.
  std::atomic<bool> compact_files_trivial_move{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CompactFilesImpl:TrivialMove",
      [&](void*) { compact_files_trivial_move.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();
  std::atomic<bool> fail_manifest{true};
  InjectManifestErrorAfterSync(
      &fail_manifest, IOStatus::Corruption("injected MANIFEST corruption"));
  Status s;
  if (compact_files) {
    CompactionOptions compact_options;
    compact_options.allow_trivial_move = trivial_move;
    s = db_->CompactFiles(compact_options, l0_files, /*output_level=*/1);
  } else {
    s = db_->CompactRange(CompactRangeOptions(), nullptr, nullptr);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_FALSE(fail_manifest.load());
  if (compact_files) {
    EXPECT_EQ(trivial_move, compact_files_trivial_move.load());
  }
  EXPECT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  Status bg_error = dbfull()->TEST_GetBGError();
  EXPECT_EQ(Status::Code::kCorruption, bg_error.code()) << bg_error.ToString();
  EXPECT_GE(bg_error.severity(), Status::Severity::kFatalError);
  Close();
  Destroy(options);
}

// A compaction commit that fails before any MANIFEST I/O is a compaction
// error, also while an older MANIFEST write error is in io_status(). The test
// leaves an old non-retryable MANIFEST write error with no background error,
// then fails the commit of a regular compaction with a Corruption before
// LogAndApply(). With paranoid_checks off, a Corruption reported as a
// compaction error sets no background error. Reported as a MANIFEST write
// error, it would stop the DB.
TEST_F(DBManifestErrorQuarantineTest,
       CompactionCommitFailureBeforeManifestWriteIsCompactionError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.paranoid_checks = false;
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  CreateAndReopenWithCF({"pikachu"}, options);
  ASSERT_OK(Put(Key(1), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_OK(Flush());
  // Move the files to the bottommost level first. That move writes the
  // MANIFEST, which would clear the old error if it ran after it.
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NO_FATAL_FAILURE(FailDropColumnFamilyThenSetOptions());
  std::atomic<int> injected{0};
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::InstallCompactionResults:BeforeLogAndApply",
      [&](void* arg) {
        injected.fetch_add(1);
        *static_cast<Status*>(arg) = Status::Corruption("injected");
      });
  // Forcing the bottommost level makes the compaction rewrite the files there,
  // so it commits through CompactionJob::Install(), and no other MANIFEST
  // write runs before that commit.
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  Status s = db_->CompactRange(compact_options, nullptr, nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_GE(injected.load(), 1);
  EXPECT_EQ(Status::Code::kCorruption, s.code()) << s.ToString();
  EXPECT_OK(dbfull()->TEST_GetBGError());
  Close();
  Destroy(options);
}

TEST_F(DBManifestErrorQuarantineTest, TrivialMoveCommitReportsNonIOError) {
  CheckCompactionCommitReportsNonIOError(/*trivial_move=*/true,
                                         /*compact_files=*/false);
}

TEST_F(DBManifestErrorQuarantineTest, CompactionCommitReportsNonIOError) {
  CheckCompactionCommitReportsNonIOError(/*trivial_move=*/false,
                                         /*compact_files=*/false);
}

TEST_F(DBManifestErrorQuarantineTest,
       CompactFilesTrivialMoveCommitReportsNonIOError) {
  CheckCompactionCommitReportsNonIOError(/*trivial_move=*/true,
                                         /*compact_files=*/true);
}

TEST_F(DBManifestErrorQuarantineTest, CompactFilesCommitReportsNonIOError) {
  CheckCompactionCommitReportsNonIOError(/*trivial_move=*/false,
                                         /*compact_files=*/true);
}

TEST_F(DBErrorHandlingFSTest, ManualResumePreservesStrongerRecoveryContext) {
  auto listener = std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  // A soft no-WAL error is only possible with auto resume enabled. Use a
  // single attempt that fails, so the error is left for a manual Resume().
  options.max_bgerror_resume_count = 1;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "value"));

  IOStatus soft_error = IOStatus::IOError("injected soft error");
  dbfull()->TEST_SetBGError(soft_error, BackgroundErrorReason::kAsyncFileOpen);
  ASSERT_EQ(Status::Severity::kSoftError,
            dbfull()->TEST_GetBGError().severity());

  IOStatus retryable_error = IOStatus::IOError("injected retryable error");
  retryable_error.SetRetryable(true);
  // Let the flush thread finish reporting its error before auto recovery gives
  // up. Otherwise the report can start a new recovery after the old one ends.
  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BackgroundCallFlush:FlushFinish:0",
        "RecoverFromRetryableBGIOError:BeforeWait0"},
       {"RecoverFromRetryableBGIOError:LoopOut",
        "ManualResumePreservesStrongerRecoveryContext:AutoResumeDone"}});
  std::atomic<bool> injected(false);
  SyncPoint::GetInstance()->SetCallBack(
      "FlushJob::WriteLevel0Table:s", [&](void* arg) {
        if (!injected.exchange(true)) {
          *static_cast<Status*>(arg) = retryable_error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  dbfull()->TEST_SetBGError(retryable_error,
                            BackgroundErrorReason::kFlushNoWAL);
  TEST_SYNC_POINT(
      "ManualResumePreservesStrongerRecoveryContext:AutoResumeDone");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(injected.load());
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());
  ASSERT_EQ(Status::Severity::kSoftError,
            dbfull()->TEST_GetBGError().severity());

  // Writes continue under the soft error. The manual resume must flush them,
  // which switches the WAL, rather than clear the error directly.
  ASSERT_OK(Put(Key(1), "value"));
  const uint64_t wal_before_recovery = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(dbfull()->Resume());
  const uint64_t wal_after_recovery = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(wal_after_recovery, wal_before_recovery)
      << "manual resume must execute the retained stronger recovery context";

  Reopen(options);
  ASSERT_EQ("value", Get(Key(0)));
  ASSERT_EQ("value", Get(Key(1)));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushWritRetryableErrorAutoRecover1) {
  // Activate the FS before the first resume
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(1), "val1"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });

  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);

  ASSERT_EQ("val1", Get(Key(1)));
  Reopen(options);
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  ASSERT_EQ("val2", Get(Key(2)));

  Destroy(options);
}

// Auto resume fromt the flush retryable IO error and set the retry limit count.
// Never activate the FS and auto resume should fail at the end
TEST_F(DBErrorHandlingFSTest, FlushWritRetryableErrorAutoRecover2) {
  // Fail all the resume and let user to resume
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(1), "val1"));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"FlushWritRetryableeErrorAutoRecover2:0",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:LoopOut",
        "FlushWritRetryableeErrorAutoRecover2:1"}});
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  TEST_SYNC_POINT("FlushWritRetryableeErrorAutoRecover2:0");
  TEST_SYNC_POINT("FlushWritRetryableeErrorAutoRecover2:1");
  fault_fs_->SetFilesystemActive(true);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  ASSERT_EQ("val1", Get(Key(1)));
  // Auto resume fails due to FS does not recover during resume. User call
  // resume manually here.
  s = dbfull()->Resume();
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_OK(s);
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());
  ASSERT_EQ("val2", Get(Key(2)));

  Destroy(options);
}

// A recovery owns the errors of its own flushes. A failed flush records its
// error as the recovery error, then calls the listeners with the DB mutex
// released, and only then would start a recovery. The running recovery can
// see the error and end in that window. The error must not start a second
// recovery: the first recovery already handles it. It retries within
// max_bgerror_resume_count, or it gives up. The test makes the window happen
// every time. The listener call for the recovery flush's error wakes the
// recovery, which waits on bg_cv_ for its flush to finish, and then waits
// until that recovery ends. Then the test checks that only one recovery
// started and that none runs.
TEST_F(DBErrorHandlingFSTest, RecoveryFlushErrorStartsNoSecondRecovery) {
  class Listener : public EventListener {
   public:
    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      bg_error.PermitUncheckedError();
      std::unique_lock<std::mutex> lock(mutex_);
      // The first call is for the error of the user's flush, which starts
      // the recovery. The second call is for the error of the recovery flush.
      if (++begin_count_ == 2) {
        db_->TEST_SignalAllBgCv();
        ended_in_window_ = cv_.wait_for(lock, std::chrono::minutes(5),
                                        [this] { return end_count_ > 0; });
      }
    }

    void OnErrorRecoveryEnd(
        const BackgroundErrorRecoveryInfo& /*info*/) override {
      std::lock_guard<std::mutex> lock(mutex_);
      end_count_++;
      cv_.notify_all();
    }

    void WaitForRecoveryEnd() {
      std::unique_lock<std::mutex> lock(mutex_);
      cv_.wait(lock, [this] { return end_count_ > 0; });
    }

    bool EndedInWindow() {
      std::lock_guard<std::mutex> lock(mutex_);
      return ended_in_window_;
    }

    DBImpl* db_ = nullptr;

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int begin_count_ = 0;
    int end_count_ = 0;
    bool ended_in_window_ = false;
  };
  auto listener = std::make_shared<Listener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  // Allow one recovery attempt. The wait after it is 1 microsecond, so the
  // recovery ends at once.
  options.max_bgerror_resume_count = 1;
  options.bgerror_resume_retry_interval = 1;
  DestroyAndReopen(options);
  listener->db_ = dbfull();

  // Hold the recovery thread at its start until the test makes every MANIFEST
  // write fail.
  SyncPoint::GetInstance()->LoadDependency(
      {{"RecoveryFlushErrorStartsNoSecondRecovery:Release",
        "RecoverFromRetryableBGIOError:BeforeStart"}});
  std::atomic<int> recoveries_started{0};
  SyncPoint::GetInstance()->SetCallBack(
      "StartRecoverFromRetryableBGIOError:RecoveryInProgress",
      [&](void*) { recoveries_started.fetch_add(1); });
  IOStatus error = IOStatus::IOError("injected retryable error");
  error.SetRetryable(true);
  // The SST write of the user's flush fails once.
  std::atomic<bool> fail_sst{true};
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable", [&](void*) {
        if (fail_sst.exchange(false)) {
          fault_fs_->SetFilesystemActive(false, error);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(Put(Key(1), "val1"));
  ASSERT_NOK(Flush());
  fault_fs_->SetFilesystemActive(true);

  // Every MANIFEST write of the recovery fails.
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestDone",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  TEST_SYNC_POINT("RecoveryFlushErrorStartsNoSecondRecovery:Release");
  listener->WaitForRecoveryEnd();
  // Wait until the flush thread is done. It returns the background error.
  ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  EXPECT_TRUE(listener->EndedInWindow());
  EXPECT_EQ(1, recoveries_started.load());
  EXPECT_FALSE(dbfull()->TEST_IsRecoveryInProgress());

  ASSERT_OK(dbfull()->Resume());
  ASSERT_EQ("val1", Get(Key(1)));
  Reopen(options);
  ASSERT_EQ("val1", Get(Key(1)));
  Destroy(options);
}

// Auto resume fromt the flush retryable IO error and set the retry limit count.
// Fail the first resume and let the second resume be successful.
TEST_F(DBErrorHandlingFSTest, ManifestWriteRetryableErrorAutoRecover) {
  // Fail the first resume and let the second resume be successful
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val"));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeStart",
        "ManifestWriteRetryableErrorAutoRecover:0"},
       {"ManifestWriteRetryableErrorAutoRecover:1",
        "RecoverFromRetryableBGIOError:BeforeWait1"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "ManifestWriteRetryableErrorAutoRecover:2"}});
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  TEST_SYNC_POINT("ManifestWriteRetryableErrorAutoRecover:0");
  fault_fs_->SetFilesystemActive(true);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  TEST_SYNC_POINT("ManifestWriteRetryableErrorAutoRecover:1");
  TEST_SYNC_POINT("ManifestWriteRetryableErrorAutoRecover:2");
  SyncPoint::GetInstance()->DisableProcessing();

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

// With manual_wal_flush, Put() returns OK while its WAL record is still in the
// WAL write buffer. If writing that buffer fails with an IOError,
// ErrorHandler sets a fatal error, because the buffered records may be lost
// (see ErrorHandler::SetBGErrorImpl()). The tests below check that a
// retryable error, before, during or racing that failure, does not hide the
// loss. During a recovery, a memtable switch resets the error of a failed WAL
// writer and moves to a new WAL (DBImpl::SwitchMemtable()). A later
// FlushWAL() must then not report success on the new WAL, unless the recovery
// flush has kept the dropped records.
class DBErrorHandlingManualWALFlushTest : public DBErrorHandlingFSTest {
 public:
  // Counts the listener calls for the start and the end of an automatic
  // recovery, and lets a test wait for the end of one.
  class RecoveryCountListener : public EventListener {
   public:
    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      bg_error.PermitUncheckedError();
      std::lock_guard<std::mutex> lock(mutex_);
      begin_count_++;
    }

    void OnErrorRecoveryEnd(
        const BackgroundErrorRecoveryInfo& /*info*/) override {
      std::lock_guard<std::mutex> lock(mutex_);
      end_count_++;
      cv_.notify_all();
    }

    void WaitForRecoveryEnd() {
      std::unique_lock<std::mutex> lock(mutex_);
      cv_.wait(lock, [this] { return end_count_ > 0; });
    }

    int begin_count() {
      std::lock_guard<std::mutex> lock(mutex_);
      return begin_count_;
    }

    int end_count() {
      std::lock_guard<std::mutex> lock(mutex_);
      return end_count_;
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int begin_count_ = 0;
    int end_count_ = 0;
  };

  Options GetManualWALFlushOptions() {
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.manual_wal_flush = true;
    options.listeners.emplace_back(recovery_listener_);
    // With this option, SetOptions() writes the OPTIONS file number to the
    // MANIFEST. The tests fail that MANIFEST write to get a retryable error.
    options.track_options_file_number_in_manifest = true;
    options.max_bgerror_resume_count = 2;
    return options;
  }

  // Holds the automatic recovery thread, if one starts, before it runs, until
  // the test reaches kReleaseRecovery.
  void HoldRecoveryThread() {
    SyncPoint::GetInstance()->LoadDependency(
        {{kReleaseRecovery, "RecoverFromRetryableBGIOError:BeforeStart"}});
  }

  // Runs SetOptions() with a retryable error on its MANIFEST write.
  void SetOptionsWithRetryableManifestError() {
    IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
    retryable.SetRetryable(true);
    SetOptionsWithManifestError(retryable);
  }

  // Runs SetOptions() with the given error on its MANIFEST write.
  void SetOptionsWithManifestError(const IOStatus& manifest_error) {
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WriteManifest",
        [&](void*) { fault_fs_->SetFilesystemActive(false, manifest_error); });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_TRUE(
        dbfull()->SetOptions({{"max_successive_merges", "2"}}).IsIOError());
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
  }

  // Runs a manual flush whose memtable switch fails to write the WAL buffer.
  // The new WAL file is created before the fault starts.
  void FlushWithWALBufferWriteError() {
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SwitchMemtable:AfterCreateWAL", [&](void*) {
          fault_fs_->SetFilesystemActive(
              false, IOStatus::IOError("injected WAL error"));
        });
    SyncPoint::GetInstance()->EnableProcessing();
    ASSERT_TRUE(dbfull()->Flush(FlushOpts()).IsIOError());
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(Status::Severity::kFatalError,
              dbfull()->TEST_GetBGError().severity());
    // The fatal error stops writes, so FlushWAL() fails.
    ASSERT_TRUE(dbfull()->FlushWAL(/*sync=*/false).IsIOError());
  }

  // Switches the memtable again, then checks that FlushWAL() still fails and
  // that the first Put() is lost after reopen.
  void CheckLostWriteStaysVisible(Options options) {
    // Writes stay stopped.
    ASSERT_TRUE(Put(Key(2), "val2").IsIOError());
    ASSERT_TRUE(dbfull()->Flush(FlushOpts()).IsIOError());
    Status flush_wal_s = dbfull()->FlushWAL(/*sync=*/false);
    // The memtable switch of the Flush() above must not reset the failed WAL
    // writer. So a direct SyncWAL(), which writes no buffer, fails on it too.
    Status sync_wal_s = dbfull()->SyncWAL();
    TEST_SYNC_POINT(kReleaseRecovery);
    SyncPoint::GetInstance()->DisableProcessing();
    EXPECT_TRUE(flush_wal_s.IsIOError())
        << "FlushWAL() must fail after the WAL buffer that held an "
           "acknowledged write was dropped, but returned "
        << flush_wal_s.ToString();
    EXPECT_TRUE(sync_wal_s.IsIOError()) << sync_wal_s.ToString();
    ASSERT_EQ(Status::Severity::kFatalError,
              dbfull()->TEST_GetBGError().severity());

    // The flush at close fails because of the fatal error, and the WAL record
    // of the first Put() was dropped. So the first Put() is lost after reopen.
    Close();
    options.env = env_;
    Reopen(options);
    // This check records the loss that a fatal WAL buffer error causes. It is
    // not the point of the test, and it would change if RocksDB learns to
    // recover the dropped records. The point of the test is the FlushWAL()
    // check above.
    ASSERT_EQ("NOT_FOUND", Get(Key(1)));
    Close();
  }

  // The results of one lost-buffer case (see the tests for the cases).
  struct LostBufferResult {
    // The status of a FlushWAL(sync=true) call made after the failed buffer
    // write.
    Status flush_wal;
    // The background error severity after that call.
    Status::Severity severity = Status::Severity::kNoError;
    // The value of Key(1) after a reopen. Close() does not flush the
    // memtables, so the reopen keeps only what is in WAL and SST files, as
    // after a crash.
    std::string value;
  };

  // Fails the buffer write of a FlushWAL() call. Before that call records its
  // error, a retryable MANIFEST error starts a recovery. The recovery then
  // runs to its end before the error is recorded, or, when
  // record_after_switch is true, only through its memtable switch.
  void FailFlushWALBeforeRecovery(bool record_after_switch) {
    std::vector<SyncPoint::SyncPointPair> deps = {
        {kReleaseRecovery, "RecoverFromRetryableBGIOError:BeforeStart"}};
    if (record_after_switch) {
      deps.push_back({"DBImpl::AtomicFlushMemTables:AfterScheduleFlush",
                      "DBErrorHandlingManualWALFlushTest:SwitchDone"});
      // The recovery flush starts only after the WAL error is recorded.
      deps.push_back({"DBErrorHandlingManualWALFlushTest:WALErrorRecorded",
                      "DBImpl::BackgroundCallFlush:Start:1"});
    }
    SyncPoint::GetInstance()->LoadDependency(deps);
    std::atomic<bool> fail_manifest{false};
    IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
    retryable.SetRetryable(true);
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::LogAndApply:WriteManifest", [&](void*) {
          if (fail_manifest.load()) {
            fault_fs_->SetFilesystemActive(false, retryable);
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::FlushWAL:BeforeWALIOStatusCheck", [&](void*) {
          fault_fs_->SetFilesystemActive(true);
          fail_manifest.store(true);
          Status s = dbfull()->SetOptions({{"max_successive_merges", "2"}});
          fail_manifest.store(false);
          fault_fs_->SetFilesystemActive(true);
          EXPECT_TRUE(s.IsIOError()) << s.ToString();
          TEST_SYNC_POINT(kReleaseRecovery);
          if (record_after_switch) {
            TEST_SYNC_POINT("DBErrorHandlingManualWALFlushTest:SwitchDone");
          } else {
            recovery_listener_->WaitForRecoveryEnd();
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    fault_fs_->SetFilesystemActive(false,
                                   IOStatus::IOError("injected WAL error"));
    ASSERT_TRUE(dbfull()->FlushWAL(/*sync=*/false).IsIOError());
    fault_fs_->SetFilesystemActive(true);
    TEST_SYNC_POINT("DBErrorHandlingManualWALFlushTest:WALErrorRecorded");
    recovery_listener_->WaitForRecoveryEnd();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // Fails the buffer write of a FlushWAL() call with the given status, which
  // must start a recovery. Waits for the end of the recovery.
  void FailFlushWALWithRecoverableStatus(const IOStatus& wal_error) {
    HoldRecoveryThread();
    SyncPoint::GetInstance()->EnableProcessing();
    fault_fs_->SetFilesystemActive(false, wal_error);
    Status s = dbfull()->FlushWAL(/*sync=*/false);
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(wal_error.code(), s.code()) << s.ToString();
    ASSERT_EQ(Status::Severity::kHardError,
              dbfull()->TEST_GetBGError().severity());
    ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());
    TEST_SYNC_POINT(kReleaseRecovery);
    recovery_listener_->WaitForRecoveryEnd();
    SyncPoint::GetInstance()->DisableProcessing();
  }

  // Calls FlushWAL(sync=true), closes the DB without a flush, reopens it, and
  // reads Key(1).
  LostBufferResult FinishLostBufferCase(Options options) {
    LostBufferResult result;
    result.flush_wal = dbfull()->FlushWAL(/*sync=*/true);
    result.severity = dbfull()->TEST_GetBGError().severity();
    Close();
    options.env = env_;
    Reopen(options);
    result.value = Get(Key(1));
    Close();
    // A FlushWAL() that returns OK must not hide a lost write.
    EXPECT_TRUE(!result.flush_wal.ok() || result.value == "val1")
        << "FlushWAL() returned OK, but Key(1) is lost";
    return result;
  }

  // Runs a manual flush whose SST write fails with a retryable error. That
  // gives a soft error: a recovery starts, but the DB is not stopped, and
  // writes go on. The sync point holds the recovery thread until the test
  // reaches kReleaseRecovery, so the recovery stays in progress. Flush() can
  // return before the error handler marks the recovery as in progress, so
  // the helper waits for that mark.
  void FlushWithRetryableSSTWriteError() {
    SyncPoint::GetInstance()->LoadDependency(
        {{kReleaseRecovery, "RecoverFromRetryableBGIOError:BeforeStart"},
         {"StartRecoverFromRetryableBGIOError:RecoveryInProgress",
          "DBErrorHandlingManualWALFlushTest:RecoveryInProgress"}});
    IOStatus retryable = IOStatus::IOError("injected retryable SST error");
    retryable.SetRetryable(true);
    SyncPoint::GetInstance()->SetCallBack(
        "BuildTable:BeforeFinishBuildTable",
        [&](void*) { fault_fs_->SetFilesystemActive(false, retryable); });
    SyncPoint::GetInstance()->EnableProcessing();
    Status s = dbfull()->Flush(FlushOpts());
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(Status::Severity::kSoftError, s.severity()) << s.ToString();
    ASSERT_EQ(Status::Severity::kSoftError,
              dbfull()->TEST_GetBGError().severity());
    TEST_SYNC_POINT("DBErrorHandlingManualWALFlushTest:RecoveryInProgress");
    ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());
  }

  // Opens a new DB, gets a soft error from FlushWithRetryableSSTWriteError(),
  // and puts Key(1) in the WAL buffer. Then a FlushWAL() call (call A) fails
  // its buffer write with wal_error, which drops the record of Key(1). The
  // window of call A is the time after its failed write and before it
  // records the error. `in_window` runs in that window, inside A's call.
  // `after_a` runs after A returns. Then the helper sets
  // *severity_after_a, releases the recovery and waits for its end.
  // `options` must come from GetManualWALFlushOptions(), called after the
  // test sets recovery_listener_ for this case.
  void FailFlushWALDuringSoftError(const Options& options,
                                   const IOStatus& wal_error,
                                   const std::function<void()>& in_window,
                                   const std::function<void()>& after_a,
                                   Status::Severity* severity_after_a) {
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_NO_FATAL_FAILURE(FlushWithRetryableSSTWriteError());
    // The record of this Put() is in the WAL buffer.
    ASSERT_OK(Put(Key(1), "val1"));

    std::atomic<bool> window_seen{false};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::FlushWAL:BeforeWALIOStatusCheck", [&](void*) {
          // Only A's failed FlushWAL() runs this.
          if (window_seen.exchange(true)) {
            return;
          }
          fault_fs_->SetFilesystemActive(true);
          in_window();
        });
    fault_fs_->SetFilesystemActive(false, wal_error);
    Status a_status = dbfull()->FlushWAL(/*sync=*/false);
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(wal_error.code(), a_status.code()) << a_status.ToString();
    ASSERT_TRUE(window_seen.load());
    after_a();
    *severity_after_a = dbfull()->TEST_GetBGError().severity();
    TEST_SYNC_POINT(kReleaseRecovery);
    recovery_listener_->WaitForRecoveryEnd();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // A retryable TimedOut, which is only a hard error.
  static IOStatus RetryableTimedOut() {
    IOStatus timed_out = IOStatus::TimedOut("injected retryable WAL error");
    timed_out.SetRetryable(true);
    return timed_out;
  }

  static FlushOptions FlushOpts() {
    FlushOptions flush_opts;
    flush_opts.allow_write_stall = true;
    return flush_opts;
  }

  static constexpr const char* kReleaseRecovery =
      "DBErrorHandlingManualWALFlushTest:ReleaseRecovery";

  std::shared_ptr<RecoveryCountListener> recovery_listener_ =
      std::make_shared<RecoveryCountListener>();
};

// The fatal WAL error comes first. A later retryable error must not start a
// recovery.
TEST_F(DBErrorHandlingManualWALFlushTest, RetryableErrorAfterLostWALBuffer) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  HoldRecoveryThread();

  // The record of this Put() stays in the WAL write buffer.
  ASSERT_OK(Put(Key(1), "val1"));
  FlushWithWALBufferWriteError();

  SetOptionsWithRetryableManifestError();
  // The retryable error is less severe, so the fatal error stays, and no
  // recovery starts.
  ASSERT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());
  EXPECT_FALSE(dbfull()->TEST_IsRecoveryInProgress());
  // The listeners are not told that a recovery begins.
  EXPECT_EQ(0, recovery_listener_->begin_count());

  CheckLostWriteStaysVisible(options);
  EXPECT_EQ(0, recovery_listener_->begin_count());
  EXPECT_EQ(0, recovery_listener_->end_count());
}

// The retryable error comes first and starts a recovery, which the sync point
// holds. The fatal WAL error then comes while that recovery is still marked
// as in progress.
TEST_F(DBErrorHandlingManualWALFlushTest, LostWALBufferDuringRecovery) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  HoldRecoveryThread();

  // The record of this Put() stays in the WAL write buffer.
  ASSERT_OK(Put(Key(1), "val1"));
  SetOptionsWithRetryableManifestError();
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  FlushWithWALBufferWriteError();
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  CheckLostWriteStaysVisible(options);
  // One recovery began, and it ended when the sync point released it.
  EXPECT_EQ(1, recovery_listener_->begin_count());
  EXPECT_EQ(1, recovery_listener_->end_count());
}

// The flush of a recovery syncs the WALs that its memtable switch closed
// (DBImpl::SyncClosedWals()). During a recovery that can still succeed, that
// sync resets the error of a failed closed WAL and tries again. Once the
// background error is fatal, no recovery can succeed, so the sync must keep
// the error. In this test, the recovery flush waits after the switch. Then a
// SyncWAL() call fails on the closed WAL, which makes the error fatal.
TEST_F(DBErrorHandlingManualWALFlushTest, NoClosedWALSyncRetryAfterFatalError) {
  // Holds the first recovery flush in OnFlushBegin(), which runs after the
  // memtable switch and before the flush syncs the closed WALs.
  class HoldRecoveryFlushListener : public EventListener {
   public:
    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      bg_error.PermitUncheckedError();
    }

    void OnFlushBegin(DB* /*db*/, const FlushJobInfo& info) override {
      if ((info.flush_reason == FlushReason::kErrorRecovery ||
           info.flush_reason == FlushReason::kErrorRecoveryRetryFlush) &&
          !held_.exchange(true)) {
        TEST_SYNC_POINT("NoClosedWALSyncRetryAfterFatalError:FlushBegin");
        TEST_SYNC_POINT("NoClosedWALSyncRetryAfterFatalError:FlushContinue");
      }
    }

   private:
    std::atomic<bool> held_{false};
  };

  Options options = GetManualWALFlushOptions();
  options.listeners.emplace_back(std::make_shared<HoldRecoveryFlushListener>());
  DestroyAndReopen(options);
  SyncPoint::GetInstance()->LoadDependency(
      {{kReleaseRecovery, "RecoverFromRetryableBGIOError:BeforeStart"},
       {"NoClosedWALSyncRetryAfterFatalError:FlushBegin",
        "NoClosedWALSyncRetryAfterFatalError:WaitForFlushBegin"},
       {"NoClosedWALSyncRetryAfterFatalError:SyncFailed",
        "NoClosedWALSyncRetryAfterFatalError:FlushContinue"}});

  ASSERT_OK(Put(Key(1), "val1"));
  SetOptionsWithRetryableManifestError();
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  std::atomic<int> closed_wal_sync_failed{0};
  std::atomic<int> closed_wal_sync_ok{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncClosedWals:Failed",
      [&](void*) { closed_wal_sync_failed++; });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SyncClosedWals:end",
                                        [&](void*) { closed_wal_sync_ok++; });

  // Let the recovery run until its flush begins. Its memtable switch has
  // written the WAL buffer and closed the WAL, which is not synced yet.
  TEST_SYNC_POINT(kReleaseRecovery);
  TEST_SYNC_POINT("NoClosedWALSyncRetryAfterFatalError:WaitForFlushBegin");
  // The sync of the closed WAL fails. The WAL writer keeps the error, and the
  // background error becomes fatal (manual_wal_flush).
  fault_fs_->SetFilesystemActive(false,
                                 IOStatus::IOError("injected WAL sync error"));
  ASSERT_TRUE(dbfull()->SyncWAL().IsIOError());
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());

  // The recovery flush continues. It must not reset the error of the closed
  // WAL, so its sync fails instead of reporting success.
  TEST_SYNC_POINT("NoClosedWALSyncRetryAfterFatalError:SyncFailed");
  recovery_listener_->WaitForRecoveryEnd();
  // The recovery can end before its flush syncs the closed WALs.
  ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
  SyncPoint::GetInstance()->DisableProcessing();
  EXPECT_EQ(1, closed_wal_sync_failed.load());
  EXPECT_EQ(0, closed_wal_sync_ok.load());
  ASSERT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());
  Close();
}

// FlushWAL() writes only the current WAL. A closed WAL had its buffer written
// by the memtable switch that closed it. So a failed sync of a closed WAL drops
// no buffered records, and FlushWAL() must still write the buffer of the
// healthy current WAL. In this test, the flush job waits, so the closed WAL
// stays in the WAL list. Then a sync fails on that closed WAL. Three callers
// sync the closed WALs first: SyncWAL(), and a write with sync=true, with and
// without enable_pipelined_write. The error is fatal (manual_wal_flush). Then
// the file system fails all writes while the DB closes, as a crash would, and
// the record that FlushWAL() wrote must be kept.
TEST_F(DBErrorHandlingManualWALFlushTest, ClosedWALSyncErrorKeepsFlushWAL) {
  enum class SyncCaller { kSyncWAL, kSyncWrite, kPipelinedSyncWrite };
  for (SyncCaller caller : {SyncCaller::kSyncWAL, SyncCaller::kSyncWrite,
                            SyncCaller::kPipelinedSyncWrite}) {
    SCOPED_TRACE("caller=" + std::to_string(static_cast<int>(caller)));
    Options options = GetManualWALFlushOptions();
    options.enable_pipelined_write = caller == SyncCaller::kPipelinedSyncWrite;
    DestroyAndReopen(options);
    SyncPoint::GetInstance()->LoadDependency(
        {{"ClosedWALSyncErrorKeepsFlushWAL:ReleaseFlush",
          "DBImpl::BackgroundCallFlush:start"}});
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_OK(Put(Key(0), "val0"));
    // The memtable switch writes the WAL buffer and closes the WAL. The flush
    // job waits, so the closed WAL is not synced and stays in the WAL list.
    FlushOptions no_wait = FlushOpts();
    no_wait.wait = false;
    ASSERT_OK(dbfull()->Flush(no_wait));
    // The record of this Put() is in the buffer of the current WAL.
    ASSERT_OK(Put(Key(1), "val1"));

    // The sync of the closed WAL fails first, so the current WAL is not
    // synced.
    fault_fs_->SetFilesystemActive(false,
                                   IOStatus::IOError("injected sync error"));
    if (caller == SyncCaller::kSyncWAL) {
      ASSERT_TRUE(dbfull()->SyncWAL().IsIOError());
    } else {
      // The record of this write also goes to the buffer of the current WAL
      // before the sync fails. The test does not check it.
      WriteOptions sync_write;
      sync_write.sync = true;
      ASSERT_TRUE(db_->Put(sync_write, Key(2), "val2").IsIOError());
    }
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(Status::Severity::kFatalError,
              dbfull()->TEST_GetBGError().severity());

    // The current WAL is healthy, so FlushWAL() writes its buffer.
    Status flush_wal_s = dbfull()->FlushWAL(/*sync=*/false);
    EXPECT_OK(flush_wal_s);
    EXPECT_TRUE(dbfull()->WALBufferIsEmpty());

    // The flush job fails because of the fatal error.
    TEST_SYNC_POINT("ClosedWALSyncErrorKeepsFlushWAL:ReleaseFlush");
    ASSERT_NOK(dbfull()->TEST_WaitForBackgroundWork());
    SyncPoint::GetInstance()->DisableProcessing();

    // Nothing can be written while the DB closes, so Key(1) is kept only if
    // FlushWAL() wrote it to the WAL file.
    fault_fs_->SetFilesystemActive(false,
                                   IOStatus::IOError("injected close error"));
    Close();
    fault_fs_->SetFilesystemActive(true);
    options.env = env_;
    Reopen(options);
    EXPECT_EQ("val1", Get(Key(1)));
    Close();
  }
}

// In the lost-buffer cases below, the record of a Put() of Key(1) is in the
// WAL buffer when a buffer write fails, so the record is dropped. A recovery
// that succeeds still keeps Key(1): its atomic flush writes all memtables to
// SST files. The cases check that a later FlushWAL(sync=true) does not report
// OK while Key(1) is lost, and that Key(1) is kept when the recovery can
// succeed.

// A retryable MANIFEST error starts a recovery first. A FlushWAL() during
// that recovery writes the buffer, the write fails and drops the buffer, and
// the error becomes fatal. The recovery then fails, so Key(1) is lost, and
// FlushWAL() fails. This is the same result as without this change. Keeping
// the buffer for the recovery switch would need FlushWAL() to fail during
// every recovery, also with a healthy WAL.
TEST_F(DBErrorHandlingManualWALFlushTest, LostBufferWhenRecoveryRunsFirst) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  HoldRecoveryThread();
  ASSERT_OK(Put(Key(1), "val1"));
  SetOptionsWithRetryableManifestError();
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  fault_fs_->SetFilesystemActive(false,
                                 IOStatus::IOError("injected WAL error"));
  Status s = dbfull()->FlushWAL(/*sync=*/false);
  fault_fs_->SetFilesystemActive(true);
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  TEST_SYNC_POINT(kReleaseRecovery);
  recovery_listener_->WaitForRecoveryEnd();
  SyncPoint::GetInstance()->DisableProcessing();

  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_TRUE(result.flush_wal.IsIOError()) << result.flush_wal.ToString();
  EXPECT_EQ(Status::Severity::kFatalError, result.severity);
  // This check records the loss. It would change if FlushWAL() learns to
  // leave the buffer to the recovery switch.
  EXPECT_EQ("NOT_FOUND", result.value);
}

// A FlushWAL() whose buffer write fails records its error only after it
// releases wal_write_mutex_. Here, a recovery switches the memtable in that
// window, and the error is recorded right after the switch, before the
// recovery flush. The recovery fails, and Key(1) is lost. FlushWAL() must not
// report OK.
TEST_F(DBErrorHandlingManualWALFlushTest,
       LostBufferRecordedAfterRecoverySwitch) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));
  FailFlushWALBeforeRecovery(/*record_after_switch=*/true);

  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_TRUE(result.flush_wal.IsIOError()) << result.flush_wal.ToString();
  // This check records the loss. It would change if RocksDB learns to
  // recover the dropped records.
  EXPECT_EQ("NOT_FOUND", result.value);
  EXPECT_EQ(Status::Severity::kFatalError, result.severity);
}

// The same window, but the whole recovery runs before the error is recorded.
// The recovery flush keeps Key(1). The recorded error is fatal, so FlushWAL()
// fails.
TEST_F(DBErrorHandlingManualWALFlushTest, LostBufferRecordedAfterRecovery) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));
  FailFlushWALBeforeRecovery(/*record_after_switch=*/false);

  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_TRUE(result.flush_wal.IsIOError()) << result.flush_wal.ToString();
  EXPECT_EQ(Status::Severity::kFatalError, result.severity);
  EXPECT_EQ("val1", result.value);
}

// The same case with paranoid_checks=false. A failed WAL write then sets no
// background error, so the recovery succeeds and FlushWAL() returns OK. The
// recovery flush keeps Key(1).
TEST_F(DBErrorHandlingManualWALFlushTest,
       LostBufferRecordedAfterRecoveryNoParanoidChecks) {
  Options options = GetManualWALFlushOptions();
  options.paranoid_checks = false;
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));
  FailFlushWALBeforeRecovery(/*record_after_switch=*/false);

  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_OK(result.flush_wal);
  EXPECT_EQ(Status::Severity::kNoError, result.severity);
  EXPECT_EQ("val1", result.value);
}

// A buffer write fails with a status that is not an IOError, so the error is
// a hard error, not a fatal one (see ErrorHandler::SetBGErrorImpl()). The
// recovery succeeds and keeps Key(1).
TEST_F(DBErrorHandlingManualWALFlushTest, RecoverableBufferWriteErrors) {
  IOStatus timed_out = IOStatus::TimedOut("injected retryable WAL error");
  timed_out.SetRetryable(true);
  IOStatus aborted = IOStatus::Aborted("injected file-scoped WAL error");
  aborted.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
  for (const IOStatus& wal_error : {timed_out, aborted}) {
    SCOPED_TRACE(wal_error.ToString());
    recovery_listener_ = std::make_shared<RecoveryCountListener>();
    Options options = GetManualWALFlushOptions();
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(1), "val1"));
    FailFlushWALWithRecoverableStatus(wal_error);

    LostBufferResult result = FinishLostBufferCase(options);
    EXPECT_OK(result.flush_wal);
    EXPECT_EQ(Status::Severity::kNoError, result.severity);
    EXPECT_EQ("val1", result.value);
  }
}

// A FlushWAL() takes the DB mutex for its stop check, and wal_write_mutex_
// for the buffer write. Here, thread B passes the stop check before A's
// buffer write fails, and waits. A recovery then resets A's failed WAL writer
// and moves to a new WAL, and A records its error before the recovery flush,
// so Key(1) is lost. When B continues, it must check again after it takes
// wal_write_mutex_, and fail instead of syncing the new WAL with OK.
TEST_F(DBErrorHandlingManualWALFlushTest, FlushWALChecksAgainUnderWALMutex) {
  Options options = GetManualWALFlushOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));

  SyncPoint::GetInstance()->LoadDependency(
      {{kReleaseRecovery, "RecoverFromRetryableBGIOError:BeforeStart"},
       {"DBImpl::AtomicFlushMemTables:AfterScheduleFlush",
        "FlushWALChecksAgainUnderWALMutex:SwitchDone"},
       {"FlushWALChecksAgainUnderWALMutex:WALErrorRecorded",
        "DBImpl::BackgroundCallFlush:Start:1"},
       {"FlushWALChecksAgainUnderWALMutex:BAfterCheck",
        "FlushWALChecksAgainUnderWALMutex:WaitForB"},
       {"FlushWALChecksAgainUnderWALMutex:ReleaseB",
        "FlushWALChecksAgainUnderWALMutex:BContinue"}});
  std::atomic<bool> b_held{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushWAL:AfterStopCheck", [&](void*) {
        // Only the first FlushWAL() call, which is B's, waits here.
        if (!b_held.exchange(true)) {
          TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:BAfterCheck");
          TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:BContinue");
        }
      });
  std::atomic<bool> fail_manifest{false};
  IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
  retryable.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (fail_manifest.load()) {
          fault_fs_->SetFilesystemActive(false, retryable);
        }
      });
  std::promise<void> b_done;
  std::future<void> b_done_future = b_done.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushWAL:BeforeWALIOStatusCheck", [&](void*) {
        // A's buffer write failed. A retryable MANIFEST error starts a
        // recovery, which runs through its memtable switch.
        fault_fs_->SetFilesystemActive(true);
        fail_manifest.store(true);
        Status s = dbfull()->SetOptions({{"max_successive_merges", "2"}});
        fail_manifest.store(false);
        fault_fs_->SetFilesystemActive(true);
        EXPECT_TRUE(s.IsIOError()) << s.ToString();
        TEST_SYNC_POINT(kReleaseRecovery);
        TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:SwitchDone");
        // B continues after the switch and finishes before A records its
        // error.
        TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:ReleaseB");
        b_done_future.wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status b_status;
  port::Thread b_thread([&] {
    b_status = dbfull()->FlushWAL(/*sync=*/true);
    b_done.set_value();
  });
  TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:WaitForB");
  fault_fs_->SetFilesystemActive(false,
                                 IOStatus::IOError("injected WAL error"));
  ASSERT_TRUE(dbfull()->FlushWAL(/*sync=*/false).IsIOError());
  fault_fs_->SetFilesystemActive(true);
  TEST_SYNC_POINT("FlushWALChecksAgainUnderWALMutex:WALErrorRecorded");
  b_thread.join();
  recovery_listener_->WaitForRecoveryEnd();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  EXPECT_TRUE(b_status.IsIOError())
      << "FlushWAL() must fail after the WAL buffer that held an "
         "acknowledged write was dropped, but returned "
      << b_status.ToString();
  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_TRUE(result.flush_wal.IsIOError()) << result.flush_wal.ToString();
  EXPECT_EQ(Status::Severity::kFatalError, result.severity);
  // This check records the loss. It would change if RocksDB learns to
  // recover the dropped records.
  EXPECT_EQ("NOT_FOUND", result.value);
}

// A memtable switch records every failed WAL buffer write as a background
// error, also with paranoid_checks=false. Here, the switch fails with a
// retryable TimedOut, which gives a hard error. The recovery memtable switch
// resets the failed writer and moves to a new WAL, but every recovery flush
// fails at its MANIFEST write. So the record of Key(1), which the failed
// switch dropped, is in no WAL file and no SST file. FlushWAL() must not
// report success on the new WAL.
TEST_F(DBErrorHandlingManualWALFlushTest, SwitchBufferErrorNoParanoidChecks) {
  Options options = GetManualWALFlushOptions();
  options.paranoid_checks = false;
  // One recovery attempt, with no wait after it.
  options.max_bgerror_resume_count = 1;
  options.bgerror_resume_retry_interval = 1;
  DestroyAndReopen(options);
  HoldRecoveryThread();

  // The record of this Put() is in the WAL write buffer when the memtable
  // switch of the flush fails to write it.
  ASSERT_OK(Put(Key(1), "val1"));
  IOStatus timed_out = IOStatus::TimedOut("injected retryable WAL error");
  timed_out.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:AfterCreateWAL",
      [&](void*) { fault_fs_->SetFilesystemActive(false, timed_out); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_NOK(dbfull()->Flush(FlushOpts()));
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  // Every MANIFEST write of the recovery fails.
  IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
  retryable.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, retryable); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestDone",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  TEST_SYNC_POINT(kReleaseRecovery);
  recovery_listener_->WaitForRecoveryEnd();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());

  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_NOK(result.flush_wal);
  EXPECT_GE(result.severity, Status::Severity::kHardError);
}

// Known gap. A soft error does not stop the DB, so FlushWAL() does not look
// at the WAL-failure mark then. Here, a retryable SST write error gives a
// soft error, and its recovery is held. Call A, a FlushWAL(), fails its
// buffer write with an IOError, which drops the record of Key(1). Before A
// records the error, a user Flush() switches the memtable. Then, still inside
// A's call, FlushWAL(sync=true) runs (call B). The switch resets A's failed
// WAL writer and moves to a new WAL, so B syncs the new WAL and returns OK.
// A then records a fatal error, so the recovery fails, and Key(1) is in no
// WAL file and no SST file. The switch cannot keep the failed writer: it
// would then fail with a fatal "Seen error" and lose Key(1) also when A's
// error is only a hard error (see SoftErrorHardWALErrorInWindow). The test
// checks that a FlushWAL() after A records its error fails.
TEST_F(DBErrorHandlingManualWALFlushTest,
       SoftErrorSwitchResetsFailedWALWriter) {
  recovery_listener_ = std::make_shared<RecoveryCountListener>();
  Options options = GetManualWALFlushOptions();
  Status switch_status;
  Status b_status;
  Status::Severity severity_after_a = Status::Severity::kNoError;
  ASSERT_NO_FATAL_FAILURE(FailFlushWALDuringSoftError(
      options, IOStatus::IOError("injected WAL error"),
      [&] {
        switch_status = dbfull()->Flush(FlushOpts());
        b_status = dbfull()->FlushWAL(/*sync=*/true);
      },
      [] {}, &severity_after_a));

  // Flush() switches the memtable, then returns the soft error, because
  // flush jobs wait for the recovery.
  EXPECT_EQ(Status::Severity::kSoftError, switch_status.severity())
      << switch_status.ToString();
  // This OK hides the loss of Key(1).
  EXPECT_OK(b_status);
  EXPECT_EQ(Status::Severity::kFatalError, severity_after_a);
  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_TRUE(result.flush_wal.IsIOError()) << result.flush_wal.ToString();
  EXPECT_EQ(Status::Severity::kFatalError, result.severity);
  EXPECT_EQ("NOT_FOUND", result.value);
}

// A WAL buffer write failure that does not become a background error
// (paranoid_checks off, or a Busy or Incomplete status) sets no WAL-failure
// mark. Here a retryable SST write error gives a soft error, and its recovery
// is held. Call A, a FlushWAL(), fails its buffer write with such an error,
// which drops the record of Key(1). Before A resets its WAL writer in
// WALIOStatusCheck(), a user Flush() switches the memtable. The switch resets
// the failed writer and moves to a new WAL, so it does not record a new error.
// Key(1) is still in the memtable, and the recovery flush writes it to an SST
// file. After the recovery, FlushWAL(sync=true) returns OK, and Key(1) is kept
// after reopen.
TEST_F(DBErrorHandlingManualWALFlushTest,
       SoftErrorSwitchResetsUnrecordedWALError) {
  struct UnrecordedErrorCase {
    bool paranoid_checks;
    IOStatus wal_error;
  };
  const UnrecordedErrorCase cases[] = {
      {false, IOStatus::IOError("injected WAL error")},
      {true, IOStatus::Busy("injected WAL error")},
      {true, status_to_io_status(Status::Incomplete("injected WAL error"))},
  };
  for (const UnrecordedErrorCase& c : cases) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(c.paranoid_checks) + " " +
                 c.wal_error.ToString());
    recovery_listener_ = std::make_shared<RecoveryCountListener>();
    Options options = GetManualWALFlushOptions();
    options.paranoid_checks = c.paranoid_checks;
    // During the soft error, the memtables wait for the recovery flush. Allow
    // more of them, so that writes do not stall.
    options.max_write_buffer_number = 4;
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_NO_FATAL_FAILURE(FlushWithRetryableSSTWriteError());
    // The record of this Put() is in the WAL buffer.
    ASSERT_OK(Put(Key(1), "val1"));

    Status switch_status;
    std::atomic<bool> in_window{false};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::FlushWAL:BeforeWALIOStatusCheck", [&](void*) {
          // Only A's failed FlushWAL() runs this.
          if (in_window.exchange(true)) {
            return;
          }
          fault_fs_->SetFilesystemActive(true);
          switch_status = dbfull()->Flush(FlushOpts());
        });
    fault_fs_->SetFilesystemActive(false, c.wal_error);
    Status a_status = dbfull()->FlushWAL(/*sync=*/false);
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(c.wal_error.code(), a_status.code()) << a_status.ToString();
    ASSERT_TRUE(in_window.load());
    // Flush() switches the memtable, then returns the soft error, because
    // flush jobs wait for the recovery.
    EXPECT_EQ(Status::Severity::kSoftError, switch_status.severity())
        << switch_status.ToString();
    ASSERT_EQ(Status::Severity::kSoftError,
              dbfull()->TEST_GetBGError().severity());
    TEST_SYNC_POINT(kReleaseRecovery);
    recovery_listener_->WaitForRecoveryEnd();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(dbfull()->TEST_GetBGError());

    LostBufferResult result = FinishLostBufferCase(options);
    EXPECT_OK(result.flush_wal);
    EXPECT_EQ("val1", result.value);
  }
}

// A retryable SST write error gives a soft error, and its recovery is held.
// Call A, a FlushWAL(), fails its buffer write with a retryable TimedOut or a
// file-scoped Aborted, which is only a hard error, and the write drops the
// record of Key(1). In A's window (before A records its error), a user
// Flush() switches the memtable, a FlushWAL(sync=true) runs (call B), or
// both, or a Put() of Key(2) follows the switch, with or without disableWAL.
// - The switch resets A's failed WAL writer and moves to a new WAL. So call
//   B and the Put() after the switch succeed.
// - Without a switch, call B writes A's failed WAL writer, which gives a
//   "Seen error" IOError, a fatal error with manual_wal_flush. B returns that
//   error but does not record it.
// In all cases, A records its own hard error, and the recovery keeps Key(1)
// and Key(2).
// Every case uses a write buffer manager. Its memory usage, and the part it
// counts for mutable memtables, must be zero after the DB is closed. A write
// into a memtable that a failed switch has marked immutable but left active
// adds memory that is never taken out of the mutable part.
TEST_F(DBErrorHandlingManualWALFlushTest, SoftErrorHardWALErrorInWindow) {
  enum class PutAfterSwitch { kNone, kLogged, kUnlogged };
  struct WindowCase {
    const char* name;
    // Whether a user Flush() switches the memtable in A's window.
    bool switch_in_window;
    // Whether call B runs in A's window, after the switch if there is one.
    bool flush_wal_in_window;
    // The Put() of Key(2) in A's window, after the switch.
    PutAfterSwitch put;
    // The expected severity of the switch status, if there is a switch.
    Status::Severity switch_severity;
    // The expected code of the status of call B, if it runs.
    Status::Code b_code;
  };
  const WindowCase cases[] = {
      {"switch", true, false, PutAfterSwitch::kNone,
       Status::Severity::kSoftError, Status::Code::kOk},
      {"switch, then call B", true, true, PutAfterSwitch::kNone,
       Status::Severity::kSoftError, Status::Code::kOk},
      {"call B", false, true, PutAfterSwitch::kNone, Status::Severity::kNoError,
       Status::Code::kIOError},
      {"switch, then Put()", true, false, PutAfterSwitch::kLogged,
       Status::Severity::kSoftError, Status::Code::kOk},
      {"switch, then unlogged Put()", true, false, PutAfterSwitch::kUnlogged,
       Status::Severity::kSoftError, Status::Code::kOk},
  };
  IOStatus aborted = IOStatus::Aborted("injected file-scoped WAL error");
  aborted.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
  // A large value makes the memtable allocate a new memory block, which the
  // write buffer manager counts.
  const std::string value2(1 << 20, 'v');
  for (const IOStatus& wal_error : {RetryableTimedOut(), aborted}) {
    for (const WindowCase& c : cases) {
      SCOPED_TRACE(wal_error.ToString() + " " + c.name);
      recovery_listener_ = std::make_shared<RecoveryCountListener>();
      Options options = GetManualWALFlushOptions();
      // During the soft error, the memtables wait for the recovery flush.
      // Allow more of them, so that writes do not stall.
      options.max_write_buffer_number = 4;
      auto write_buffer_manager =
          std::make_shared<WriteBufferManager>(/*buffer_size=*/64 << 20);
      options.write_buffer_manager = write_buffer_manager;

      Status switch_status;
      Status b_status;
      Status put_status;
      Status::Severity severity_in_window = Status::Severity::kNoError;
      Status::Severity severity_after_a = Status::Severity::kNoError;
      ASSERT_NO_FATAL_FAILURE(FailFlushWALDuringSoftError(
          options, wal_error,
          [&] {
            if (c.switch_in_window) {
              switch_status = dbfull()->Flush(FlushOpts());
            }
            if (c.flush_wal_in_window) {
              b_status = dbfull()->FlushWAL(/*sync=*/true);
            }
            if (c.put != PutAfterSwitch::kNone) {
              WriteOptions write_options;
              write_options.disableWAL = c.put == PutAfterSwitch::kUnlogged;
              put_status = dbfull()->Put(write_options, Key(2), value2);
            }
            severity_in_window = dbfull()->TEST_GetBGError().severity();
          },
          [] {}, &severity_after_a));

      if (c.switch_in_window) {
        EXPECT_EQ(c.switch_severity, switch_status.severity())
            << switch_status.ToString();
      } else {
        ASSERT_OK(switch_status);
      }
      EXPECT_EQ(c.b_code, b_status.code()) << b_status.ToString();
      EXPECT_OK(put_status);
      EXPECT_EQ(Status::Severity::kSoftError, severity_in_window);
      EXPECT_EQ(Status::Severity::kHardError, severity_after_a);

      LostBufferResult result = FinishLostBufferCase(options);
      EXPECT_OK(result.flush_wal);
      EXPECT_EQ(Status::Severity::kNoError, result.severity);
      EXPECT_EQ("val1", result.value);
      EXPECT_EQ(0, write_buffer_manager->memory_usage());
      EXPECT_EQ(0, write_buffer_manager->mutable_memtable_memory_usage());
      if (c.put != PutAfterSwitch::kNone) {
        options.env = env_;
        Reopen(options);
        // Compare without printing a 1 MB value on a failure.
        const std::string value_after_reopen = Get(Key(2));
        EXPECT_TRUE(value_after_reopen == value2)
            << "Key(2) has " << value_after_reopen.size() << " bytes";
        Close();
      }
    }
  }
}

// A retryable SST write error gives a soft error, and its recovery is held.
// Call A, a FlushWAL(), fails its buffer write with a retryable TimedOut,
// which is only a hard error, and the write drops the record of Key(1). In
// A's window, call B, a FlushWAL(sync=true) in another thread, passes both
// stop checks while the DB is not stopped. Then A records its hard error,
// which stops the DB, and only then B writes A's failed WAL writer and gets
// "Seen error". B must leave the recording to A, even though the DB is
// stopped now, because A has already recorded its own error. Otherwise, B
// records a fatal error, and the recovery cannot keep Key(1).
TEST_F(DBErrorHandlingManualWALFlushTest,
       FlushWALLeavesErrorToFailedCallAfterDBStops) {
  recovery_listener_ = std::make_shared<RecoveryCountListener>();
  Options options = GetManualWALFlushOptions();
  options.max_write_buffer_number = 4;
  // FailFlushWALDuringSoftError() loads its own sync point dependencies and
  // clears the callbacks before call A, so the threads wait on these
  // promises in a callback that is set in A's window.
  std::promise<void> b_passed_stop_checks;
  std::promise<void> a_recorded_error;
  std::shared_future<void> a_recorded_future =
      a_recorded_error.get_future().share();
  std::atomic<bool> b_waited{false};
  Status b_status;
  port::Thread b_thread;
  // Lets B go on and joins it. It runs after A records its error, and on
  // every early return, so that a failed check does not leave B joinable.
  bool b_released = false;
  auto release_b = [&] {
    if (!b_released) {
      b_released = true;
      a_recorded_error.set_value();
    }
    if (b_thread.joinable()) {
      b_thread.join();
    }
  };
  Defer release_b_at_exit([&] { release_b(); });
  Status::Severity severity_after_a = Status::Severity::kNoError;
  ASSERT_NO_FATAL_FAILURE(FailFlushWALDuringSoftError(
      options, RetryableTimedOut(),
      [&] {
        // Call B is the first FlushWAL() to reach this point from now on. It
        // holds wal_write_mutex_ here.
        SyncPoint::GetInstance()->SetCallBack(
            "DBImpl::FlushWAL:BeforeWriteBuffer", [&](void*) {
              if (b_waited.exchange(true)) {
                return;
              }
              b_passed_stop_checks.set_value();
              a_recorded_future.wait();
            });
        b_thread =
            port::Thread([&] { b_status = dbfull()->FlushWAL(/*sync=*/true); });
        // The timeout makes a regression fail instead of hang.
        EXPECT_EQ(std::future_status::ready,
                  b_passed_stop_checks.get_future().wait_for(
                      std::chrono::seconds(30)));
      },
      release_b, &severity_after_a));

  EXPECT_EQ(Status::Code::kIOError, b_status.code()) << b_status.ToString();
  // A's hard error stays. B does not record a fatal error.
  EXPECT_EQ(Status::Severity::kHardError, severity_after_a);
  LostBufferResult result = FinishLostBufferCase(options);
  EXPECT_OK(result.flush_wal);
  EXPECT_EQ(Status::Severity::kNoError, result.severity);
  EXPECT_EQ("val1", result.value);
}

// Without manual_wal_flush, every write puts its record into the WAL file at
// once, so the WAL-failure mark is never set. Here a retryable SST write error
// gives a soft error, and its recovery is held. A SyncWAL() fails on the
// current WAL. Before SyncWAL() records the error, a user Flush() switches the
// memtable. The switch resets the failed writer and moves to a new WAL, so it
// does not record a new, fatal error. The recovery then clears the error, and
// writes work again. The test runs with paranoid_checks off, where the sync
// error sets no background error, and with a retryable sync error, which gives
// a hard error.
TEST_F(DBErrorHandlingManualWALFlushTest,
       SoftErrorSwitchAfterWALSyncErrorNoManualFlush) {
  IOStatus retryable = IOStatus::IOError("injected retryable WAL sync error");
  retryable.SetRetryable(true);
  struct SyncErrorCase {
    bool paranoid_checks;
    IOStatus sync_error;
  };
  const SyncErrorCase cases[] = {
      {false, IOStatus::IOError("injected WAL sync error")},
      {true, retryable},
  };
  for (const SyncErrorCase& c : cases) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(c.paranoid_checks) + " " +
                 c.sync_error.ToString());
    recovery_listener_ = std::make_shared<RecoveryCountListener>();
    Options options = GetManualWALFlushOptions();
    options.manual_wal_flush = false;
    options.paranoid_checks = c.paranoid_checks;
    options.max_write_buffer_number = 4;
    DestroyAndReopen(options);
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_NO_FATAL_FAILURE(FlushWithRetryableSSTWriteError());
    ASSERT_OK(Put(Key(1), "val1"));

    // SyncWAL() also syncs the closed WAL that the failed flush left. Only
    // the first sync of the current WAL fails.
    const uint64_t current_wal = dbfull()->TEST_GetCurrentLogNumber();
    Status switch_status;
    std::atomic<bool> fail_sync{true};
    std::atomic<bool> in_window{false};
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SyncWalImpl:BeforeSyncWAL", [&](void* arg) {
          if (static_cast<log::Writer*>(arg)->get_log_number() == current_wal &&
              fail_sync.exchange(false)) {
            fault_fs_->SetFilesystemActive(false, c.sync_error);
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::SyncWalImpl:AfterSyncWAL", [&](void* arg) {
          auto* wal_and_status =
              static_cast<std::pair<log::Writer*, IOStatus*>*>(arg);
          if (wal_and_status->first->get_log_number() != current_wal ||
              in_window.exchange(true)) {
            return;
          }
          fault_fs_->SetFilesystemActive(true);
          EXPECT_EQ(c.sync_error.code(), wal_and_status->second->code())
              << wal_and_status->second->ToString();
          switch_status = dbfull()->Flush(FlushOpts());
        });
    Status sync_status = dbfull()->SyncWAL();
    ASSERT_EQ(c.sync_error.code(), sync_status.code())
        << sync_status.ToString();
    ASSERT_TRUE(in_window.load());
    EXPECT_EQ(Status::Severity::kSoftError, switch_status.severity())
        << switch_status.ToString();
    ASSERT_LT(dbfull()->TEST_GetBGError().severity(),
              Status::Severity::kFatalError);
    TEST_SYNC_POINT(kReleaseRecovery);
    recovery_listener_->WaitForRecoveryEnd();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    ASSERT_OK(dbfull()->TEST_GetBGError());

    ASSERT_OK(Put(Key(2), "val2"));
    Close();
    options.env = env_;
    Reopen(options);
    ASSERT_EQ("val1", Get(Key(1)));
    ASSERT_EQ("val2", Get(Key(2)));
    Close();
  }
}

// After a WAL buffer write fails, FlushWAL() returns the background error, so
// LockWAL(), checkpoints and backups fail too and leave nothing behind. Here
// the error is a hard error (a retryable TimedOut is not an IOError), with no
// automatic recovery. A manual Resume() recovers, and its flush keeps the
// record whose buffer was dropped. Then all these calls succeed.
TEST_F(DBErrorHandlingManualWALFlushTest,
       FlushWALCallersFailAfterWALWriteError) {
  Options options = GetManualWALFlushOptions();
  // No automatic recovery, so the hard error stays until Resume().
  options.max_bgerror_resume_count = 0;
  DestroyAndReopen(options);
  const std::string checkpoint_dir =
      test::PerThreadDBPath(env_, "manual_wal_flush_checkpoint");
  const std::string backup_dir =
      test::PerThreadDBPath(env_, "manual_wal_flush_backup");
  ASSERT_OK(DestroyDir(env_, checkpoint_dir));
  ASSERT_OK(DestroyDir(env_, checkpoint_dir + ".tmp"));
  ASSERT_OK(DestroyDir(env_, backup_dir));

  // The record of this Put() is in the WAL write buffer when its write fails.
  ASSERT_OK(Put(Key(1), "val1"));
  IOStatus timed_out = IOStatus::TimedOut("injected retryable WAL error");
  timed_out.SetRetryable(true);
  fault_fs_->SetFilesystemActive(false, timed_out);
  ASSERT_TRUE(dbfull()->FlushWAL(/*sync=*/false).IsTimedOut());
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  ASSERT_NOK(dbfull()->FlushWAL(/*sync=*/false));
  ASSERT_NOK(dbfull()->FlushWAL(/*sync=*/true));
  // LockWAL() undoes its lock when FlushWAL() fails.
  ASSERT_NOK(dbfull()->LockWAL());

  Checkpoint* checkpoint_ptr = nullptr;
  ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint_ptr));
  std::unique_ptr<Checkpoint> checkpoint(checkpoint_ptr);
  // A log_size_for_flush this large skips the memtable flush, which would
  // fail first because of the background error.
  const uint64_t kNoFlush = std::numeric_limits<uint64_t>::max();
  ASSERT_NOK(checkpoint->CreateCheckpoint(checkpoint_dir, kNoFlush));
  ASSERT_TRUE(env_->FileExists(checkpoint_dir).IsNotFound());
  ASSERT_TRUE(env_->FileExists(checkpoint_dir + ".tmp").IsNotFound());

  BackupEngine* backup_engine_ptr = nullptr;
  ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(backup_dir),
                               &backup_engine_ptr));
  std::unique_ptr<BackupEngine> backup_engine(backup_engine_ptr);
  ASSERT_NOK(backup_engine->CreateNewBackup(db_.get()));
  std::vector<BackupInfo> backup_infos;
  backup_engine->GetBackupInfo(&backup_infos);
  ASSERT_TRUE(backup_infos.empty());

  ASSERT_OK(dbfull()->Resume());
  ASSERT_EQ(Status::Severity::kNoError, dbfull()->TEST_GetBGError().severity());
  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/true));
  ASSERT_OK(dbfull()->LockWAL());
  ASSERT_OK(dbfull()->UnlockWAL());
  ASSERT_OK(checkpoint->CreateCheckpoint(checkpoint_dir, kNoFlush));
  ASSERT_OK(backup_engine->CreateNewBackup(db_.get()));
  backup_engine->GetBackupInfo(&backup_infos);
  ASSERT_EQ(1U, backup_infos.size());
  ASSERT_OK(backup_engine->VerifyBackup(backup_infos[0].backup_id));
  backup_engine.reset();
  checkpoint.reset();

  // The DB and the checkpoint keep the record.
  Close();
  options.env = env_;
  Reopen(options);
  ASSERT_EQ("val1", Get(Key(1)));
  Close();
  std::unique_ptr<DB> checkpoint_db;
  ASSERT_OK(DB::OpenForReadOnly(options, checkpoint_dir, &checkpoint_db));
  std::string value;
  ASSERT_OK(checkpoint_db->Get(ReadOptions(), Key(1), &value));
  ASSERT_EQ("val1", value);
  checkpoint_db.reset();
  ASSERT_OK(DestroyDir(env_, checkpoint_dir));
  ASSERT_OK(DestroyDir(env_, backup_dir));
}

// While the DB is stopped by an error that does not come from the WAL, and no
// recovery is in progress, the WAL is healthy. FlushWAL(sync=true), LockWAL(),
// checkpoints and backups then work, and the synced record survives a crash.
// The test drops all unsynced data at close, as a crash would.
class DBErrorHandlingManualWALFlushHealthyWALTest
    : public DBErrorHandlingManualWALFlushTest {
 public:
  // Puts Key(1), whose record stays in the WAL write buffer, then calls
  // FlushWAL(sync=true) and the other FlushWAL() callers while the DB is
  // stopped, and checks that Key(1) survives the crash.
  void CheckFlushWALWorks(Options options) {
    ASSERT_OK(dbfull()->FlushWAL(/*sync=*/true));
    ASSERT_OK(dbfull()->LockWAL());
    ASSERT_OK(dbfull()->UnlockWAL());
    const std::string backup_dir =
        test::PerThreadDBPath(env_, "manual_wal_flush_healthy_backup");
    ASSERT_OK(DestroyDir(env_, backup_dir));
    BackupEngine* backup_engine_ptr = nullptr;
    ASSERT_OK(BackupEngine::Open(env_, BackupEngineOptions(backup_dir),
                                 &backup_engine_ptr));
    std::unique_ptr<BackupEngine> backup_engine(backup_engine_ptr);
    ASSERT_OK(backup_engine->CreateNewBackup(db_.get()));
    backup_engine.reset();
    ASSERT_OK(DestroyDir(env_, backup_dir));

    // The close drops all unsynced data.
    Close();
    options.env = env_;
    Reopen(options);
    ASSERT_EQ("val1", Get(Key(1)));
    Close();
  }

  Options GetHealthyWALOptions() {
    Options options = GetManualWALFlushOptions();
    fault_fs_->SetInjectUnsyncedDataLoss(true);
    return options;
  }
};

// A retryable MANIFEST error gives a hard error, and every recovery attempt
// fails. Once the recovery gives up, FlushWAL(sync=true) syncs the record.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest, HardErrorRecoveryFails) {
  Options options = GetHealthyWALOptions();
  options.bgerror_resume_retry_interval = 1;
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));

  // Every MANIFEST write fails until the recovery gives up.
  IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
  retryable.SetRetryable(true);
  std::atomic<bool> fail_manifest{true};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (fail_manifest.load()) {
          fault_fs_->SetFilesystemActive(false, retryable);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestDone",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_TRUE(
      dbfull()->SetOptions({{"max_successive_merges", "2"}}).IsIOError());
  fault_fs_->SetFilesystemActive(true);
  recovery_listener_->WaitForRecoveryEnd();
  fail_manifest.store(false);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_GE(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kHardError);
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());

  CheckFlushWALWorks(options);
}

// With paranoid_checks=false, a failed WAL buffer write sets no background
// error. WALIOStatusCheck() resets the WAL writer, and the WAL stays in use. A
// later memtable switch, with or without a soft-error recovery in progress,
// then works as usual. A later Put() and FlushWAL(sync=true) succeed, and the
// synced record survives a crash.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest,
       IgnoredWALErrorThenMemtableSwitch) {
  for (bool soft_error : {false, true}) {
    SCOPED_TRACE(soft_error ? "soft-error recovery" : "no recovery");
    recovery_listener_ = std::make_shared<RecoveryCountListener>();
    Options options = GetHealthyWALOptions();
    options.paranoid_checks = false;
    // During the soft error, two memtables wait for the recovery flush. Allow
    // more, so that writes do not stall.
    options.max_write_buffer_number = 4;
    DestroyAndReopen(options);
    if (soft_error) {
      ASSERT_OK(Put(Key(0), "val0"));
      ASSERT_NO_FATAL_FAILURE(FlushWithRetryableSSTWriteError());
    }
    ASSERT_OK(Put(Key(1), "val1"));
    fault_fs_->SetFilesystemActive(false,
                                   IOStatus::IOError("injected WAL error"));
    ASSERT_TRUE(dbfull()->FlushWAL(/*sync=*/false).IsIOError());
    fault_fs_->SetFilesystemActive(true);
    ASSERT_EQ(
        soft_error ? Status::Severity::kSoftError : Status::Severity::kNoError,
        dbfull()->TEST_GetBGError().severity());

    // The memtable switch writes the buffer of the reset WAL writer and moves
    // to a new WAL. During the soft error, Flush() still switches the
    // memtable, but it returns the soft error, because flush jobs wait for the
    // recovery.
    Status flush_s = dbfull()->Flush(FlushOpts());
    if (soft_error) {
      ASSERT_EQ(Status::Severity::kSoftError, flush_s.severity())
          << flush_s.ToString();
    } else {
      ASSERT_OK(flush_s);
    }
    ASSERT_OK(Put(Key(2), "val2"));
    ASSERT_OK(dbfull()->FlushWAL(/*sync=*/true));
    if (soft_error) {
      TEST_SYNC_POINT(kReleaseRecovery);
      recovery_listener_->WaitForRecoveryEnd();
      SyncPoint::GetInstance()->DisableProcessing();
      ASSERT_EQ(Status::Severity::kNoError,
                dbfull()->TEST_GetBGError().severity());
    }

    // The close drops all unsynced data.
    Close();
    options.env = env_;
    Reopen(options);
    ASSERT_EQ("val2", Get(Key(2)));
    // The flush (or the recovery flush) wrote Key(1) to an SST file.
    ASSERT_EQ("val1", Get(Key(1)));
    Close();
    fault_fs_->SetInjectUnsyncedDataLoss(false);
  }
}

// A MANIFEST write error that is not retryable gives a fatal error, which has
// no recovery. FlushWAL(sync=true) syncs the record.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest, FatalError) {
  Options options = GetHealthyWALOptions();
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));

  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        fault_fs_->SetFilesystemActive(
            false, IOStatus::IOError("injected MANIFEST error"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_TRUE(
      dbfull()->SetOptions({{"max_successive_merges", "2"}}).IsIOError());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(Status::Severity::kFatalError,
            dbfull()->TEST_GetBGError().severity());

  CheckFlushWALWorks(options);
}

// A WAL buffer write failure that does not become a background error
// (paranoid_checks off, or a Busy or Incomplete status) only resets the WAL
// writer, and the WAL stays in use. So it must not make a later FlushWAL()
// fail when an unrelated fatal error stops the DB.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest,
       IgnoredWALErrorThenFatalError) {
  struct IgnoredErrorCase {
    bool paranoid_checks;
    IOStatus wal_error;
  };
  const IgnoredErrorCase cases[] = {
      {false, IOStatus::IOError("injected WAL error")},
      {true, IOStatus::Busy("injected WAL error")},
      {true, status_to_io_status(Status::Incomplete("injected WAL error"))},
  };
  for (const IgnoredErrorCase& c : cases) {
    SCOPED_TRACE("paranoid_checks=" + std::to_string(c.paranoid_checks) + " " +
                 c.wal_error.ToString());
    Options options = GetHealthyWALOptions();
    options.paranoid_checks = c.paranoid_checks;
    DestroyAndReopen(options);

    // The buffer write fails and drops the record of Key(0). No background
    // error is set.
    ASSERT_OK(Put(Key(0), "val0"));
    fault_fs_->SetFilesystemActive(false, c.wal_error);
    ASSERT_NOK(dbfull()->FlushWAL(/*sync=*/false));
    fault_fs_->SetFilesystemActive(true);
    ASSERT_OK(dbfull()->TEST_GetBGError());

    // The record of this Put() stays in the WAL write buffer. Then a MANIFEST
    // write error that is not retryable gives a fatal error.
    ASSERT_OK(Put(Key(1), "val1"));
    SetOptionsWithManifestError(IOStatus::IOError("injected MANIFEST error"));
    ASSERT_EQ(Status::Severity::kFatalError,
              dbfull()->TEST_GetBGError().severity());

    CheckFlushWALWorks(options);
  }
}

// A write with sync=true writes and syncs its WAL record, then fsyncs the WAL
// directory the first time. When only that directory fsync fails, the current
// WAL lost no records, so the error must not block FlushWAL(). The WAL
// directory stays marked as not synced, so FlushWAL(sync=true) tries the
// directory fsync again.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest, WALDirFsyncError) {
  Options options = GetHealthyWALOptions();
  DestroyAndReopen(options);
  // Only the directory fsync of this thread fails. The thread is the write
  // group leader, so it runs the directory fsync of the write below.
  fault_fs_->SetThreadLocalErrorContext(
      FaultInjectionIOType::kMetadataWrite, /*seed=*/7, /*one_in=*/1,
      /*retryable=*/false, /*has_data_loss=*/false);
  fault_fs_->EnableThreadLocalErrorInjection(
      FaultInjectionIOType::kMetadataWrite);
  WriteOptions sync_write;
  sync_write.sync = true;
  Status s = dbfull()->Put(sync_write, Key(1), "val1");
  fault_fs_->DisableThreadLocalErrorInjection(
      FaultInjectionIOType::kMetadataWrite);
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  ASSERT_GE(dbfull()->TEST_GetBGError().severity(),
            Status::Severity::kHardError);

  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/false));
  // FlushWAL(sync=true) tries the directory fsync again, so it fails while
  // the directory fsync fails.
  fault_fs_->EnableThreadLocalErrorInjection(
      FaultInjectionIOType::kMetadataWrite);
  s = dbfull()->FlushWAL(/*sync=*/true);
  fault_fs_->DisableThreadLocalErrorInjection(
      FaultInjectionIOType::kMetadataWrite);
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  ASSERT_OK(dbfull()->FlushWAL(/*sync=*/true));
  ASSERT_OK(dbfull()->LockWAL());
  ASSERT_OK(dbfull()->UnlockWAL());

  // The close drops all unsynced data. The record was synced before the
  // first directory fsync failed.
  Close();
  options.env = env_;
  Reopen(options);
  ASSERT_EQ("val1", Get(Key(1)));
  Close();
}

// A retryable MANIFEST error starts a recovery, and every recovery attempt
// fails. While the recovery waits for its next attempt, FlushWAL(sync=true)
// syncs the record.
TEST_F(DBErrorHandlingManualWALFlushHealthyWALTest,
       FlushWALDuringFailingRecovery) {
  Options options = GetHealthyWALOptions();
  options.max_bgerror_resume_count = std::numeric_limits<int>::max();
  // The recovery waits this long before its next attempt. The close ends the
  // wait.
  options.bgerror_resume_retry_interval = 600 * 1000 * 1000;
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val1"));

  // Every MANIFEST write fails.
  IOStatus retryable = IOStatus::IOError("injected retryable MANIFEST error");
  retryable.SetRetryable(true);
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, retryable); });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifestDone",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeWait1",
        "FlushWALDuringFailingRecovery:FirstAttemptFailed"}});
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_TRUE(
      dbfull()->SetOptions({{"max_successive_merges", "2"}}).IsIOError());
  fault_fs_->SetFilesystemActive(true);
  TEST_SYNC_POINT("FlushWALDuringFailingRecovery:FirstAttemptFailed");
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  CheckFlushWALWorks(options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBErrorHandlingFSTest, ManifestWriteNoWALRetryableErrorAutoRecover) {
  // Fail the first resume and let the second resume be successful
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo = WriteOptions();
  wo.disableWAL = true;
  ASSERT_OK(Put(Key(0), "val", wo));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val", wo));
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:BeforeStart",
        "ManifestWriteNoWALRetryableErrorAutoRecover:0"},
       {"ManifestWriteNoWALRetryableErrorAutoRecover:1",
        "RecoverFromRetryableBGIOError:BeforeWait1"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "ManifestWriteNoWALRetryableErrorAutoRecover:2"}});
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  TEST_SYNC_POINT("ManifestWriteNoWALRetryableErrorAutoRecover:0");
  fault_fs_->SetFilesystemActive(true);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
  TEST_SYNC_POINT("ManifestWriteNoWALRetryableErrorAutoRecover:1");
  TEST_SYNC_POINT("ManifestWriteNoWALRetryableErrorAutoRecover:2");
  SyncPoint::GetInstance()->DisableProcessing();

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  Close();
}

TEST_F(DBErrorHandlingFSTest,
       CompactionManifestWriteRetryableErrorAutoRecover) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;
  std::string old_manifest;
  std::string new_manifest;
  std::atomic<bool> fail_manifest(false);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Put(Key(2), "val"));
  ASSERT_OK(Flush());

  listener->OverrideBGError(Status(error_msg, Status::Severity::kHardError));
  listener->EnableAutoRecovery(false);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      // Wait for flush of 2nd L0 file before starting compaction
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"},
       // Wait for compaction to detect manifest write error
       {"BackgroundCallCompaction:1", "CompactionManifestWriteErrorAR:0"},
       // Make compaction thread wait for error to be cleared
       {"CompactionManifestWriteErrorAR:1",
        "DBImpl::BackgroundCallCompaction:FoundObsoleteFiles"},
       {"CompactionManifestWriteErrorAR:2",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       // Fail the first resume, before the wait in resume
       {"RecoverFromRetryableBGIOError:BeforeResume0",
        "CompactionManifestWriteErrorAR:3"},
       // Activate the FS before the second resume
       {"CompactionManifestWriteErrorAR:4",
        "RecoverFromRetryableBGIOError:BeforeResume1"},
       // Wait the auto resume be sucessful
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "CompactionManifestWriteErrorAR:5"}});
  // trigger manifest write failure in compaction thread
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) { fail_manifest.store(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        if (fail_manifest.load()) {
          fault_fs_->SetFilesystemActive(false, error_msg);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:0");
  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:1");

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:2");
  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:3");
  fault_fs_->SetFilesystemActive(true);
  SyncPoint::GetInstance()->ClearAllCallBacks();
  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:4");
  TEST_SYNC_POINT("CompactionManifestWriteErrorAR:5");
  SyncPoint::GetInstance()->DisableProcessing();

  new_manifest = GetManifestNameFromLiveFiles();
  ASSERT_NE(new_manifest, old_manifest);

  Reopen(options);
  ASSERT_EQ("val", Get(Key(0)));
  ASSERT_EQ("val", Get(Key(1)));
  ASSERT_EQ("val", Get(Key(2)));
  Close();
}

// A DB::CompactFiles() MANIFEST write fails while automatic recovery is between
// its recovery flush and ClearBGError(). The failed write leaves the VersionSet
// without a MANIFEST writer and quarantines the files that the edit adds (the
// compaction output, or the trivially moved file), so it must fail that
// recovery attempt. The next attempt writes a new MANIFEST, which clears the
// quarantine. After a compaction, recovery resumes while CompactFiles() has
// released the DB mutex after installing the result, so the error must already
// be reported then. A trivial move releases the mutex only after returning.
TEST_F(DBErrorHandlingFSTest,
       CompactFilesManifestWriteErrorDuringAutoRecovery) {
  // Set only in the thread that runs automatic recovery.
  static thread_local bool in_recovery_thread = false;
  for (bool allow_trivial_move : {false, true}) {
    SCOPED_TRACE("allow_trivial_move=" + std::to_string(allow_trivial_move));
    Options options = GetDefaultOptions();
    options.env = fault_env_.get();
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.max_bgerror_resume_count = 2;
    options.bgerror_resume_retry_interval = 100000;  // 0.1 second
    DestroyAndReopen(options);

    // One L0 file for CompactFiles() and unflushed data for the recovery flush
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_OK(Flush());
    ASSERT_OK(Put(Key(1), "val1"));
    ColumnFamilyMetaData cf_meta;
    db_->GetColumnFamilyMetaData(&cf_meta);
    ASSERT_EQ(1U, cf_meta.levels[0].files.size());
    const std::vector<std::string> input_files{cf_meta.levels[0].files[0].name};

    IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
    error_msg.SetRetryable(true);
    std::atomic<int> resume_attempts{0};
    std::atomic<bool> recovery_paused{false};
    std::atomic<bool> fail_manifest_write{false};
    SyncPoint::GetInstance()->LoadDependency(
        {{"DBErrorHandlingFSTest::ReleaseAutoRecovery",
          "RecoverFromRetryableBGIOError:BeforeStart"},
         {"DBErrorHandlingFSTest::RecoveryBeforeClearBGError",
          "DBErrorHandlingFSTest::CompactFiles"},
         {"DBErrorHandlingFSTest::ResumeRecovery",
          "DBErrorHandlingFSTest::ContinueRecovery"},
         {"DBErrorHandlingFSTest::RecoveryAttemptEnded",
          "DBErrorHandlingFSTest::AfterRecoveryAttempt"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess",
          "DBErrorHandlingFSTest::AutoRecoveryDone"}});
    SyncPoint::GetInstance()->SetCallBack(
        "RecoverFromRetryableBGIOError:BeforeStart",
        [&](void*) { in_recovery_thread = true; });
    SyncPoint::GetInstance()->SetCallBack(
        "RecoverFromRetryableBGIOError:BeforeResume0",
        [&](void*) { resume_attempts.fetch_add(1); });
    // A recovery attempt ends by failing or by succeeding. Without the error
    // from CompactFiles(), the first attempt succeeds, and the test fails on
    // the attempt count below instead of waiting for a failed attempt.
    auto end_recovery_attempt = [](void*) {
      TEST_SYNC_POINT("DBErrorHandlingFSTest::RecoveryAttemptEnded");
    };
    SyncPoint::GetInstance()->SetCallBack(
        "RecoverFromRetryableBGIOError:BeforeWait0", end_recovery_attempt);
    SyncPoint::GetInstance()->SetCallBack(
        "RecoverFromRetryableBGIOError:RecoverSuccess", end_recovery_attempt);
    // ResumeImpl() purges obsolete files with the DB mutex released, after its
    // recovery flush has written the MANIFEST and before ClearBGError().
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::PurgeObsoleteFiles:Begin", [&](void*) {
          if (in_recovery_thread && !recovery_paused.exchange(true)) {
            TEST_SYNC_POINT(
                "DBErrorHandlingFSTest::RecoveryBeforeClearBGError");
            TEST_SYNC_POINT("DBErrorHandlingFSTest::ContinueRecovery");
          }
        });
    SyncPoint::GetInstance()->SetCallBack(
        "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
          if (fail_manifest_write.exchange(false)) {
            *static_cast<IOStatus*>(arg) = error_msg;
          }
        });
    // Reached only after a compaction, not after a trivial move. Holds
    // CompactFiles() without the DB mutex until that recovery attempt ends.
    SyncPoint::GetInstance()->SetCallBack(
        "DBImpl::CompactFilesImpl:AfterInstallUnlocked", [&](void*) {
          TEST_SYNC_POINT("DBErrorHandlingFSTest::ResumeRecovery");
          TEST_SYNC_POINT("DBErrorHandlingFSTest::AfterRecoveryAttempt");
        });
    SyncPoint::GetInstance()->EnableProcessing();

    // A retryable WAL write error stops writes and starts automatic recovery.
    fault_fs_->SetFilesystemActive(false, error_msg);
    ASSERT_EQ(Status::Code::kIOError, Put(Key(2), "val2").code());
    fault_fs_->SetFilesystemActive(true);
    TEST_SYNC_POINT("DBErrorHandlingFSTest::ReleaseAutoRecovery");

    TEST_SYNC_POINT("DBErrorHandlingFSTest::CompactFiles");
    fail_manifest_write.store(true);
    CompactionOptions compact_options;
    compact_options.allow_trivial_move = allow_trivial_move;
    Status s = dbfull()->CompactFiles(compact_options, input_files,
                                      /*output_level=*/1);
    ASSERT_EQ(Status::Code::kIOError, s.code());
    if (allow_trivial_move) {
      TEST_SYNC_POINT("DBErrorHandlingFSTest::ResumeRecovery");
    }

    TEST_SYNC_POINT("DBErrorHandlingFSTest::AutoRecoveryDone");
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    // The first attempt fails on the CompactFiles() MANIFEST write error, and
    // the second writes a new MANIFEST and succeeds.
    ASSERT_EQ(2, resume_attempts.load());
    ASSERT_OK(dbfull()->TEST_GetBGError());
    ASSERT_TRUE(dbfull()->TEST_GetFilesToQuarantine().empty());

    Reopen(options);
    ASSERT_EQ("val0", Get(Key(0)));
    ASSERT_EQ("val1", Get(Key(1)));
    ASSERT_EQ("NOT_FOUND", Get(Key(2)));
  }
}

// A DB::CompactFiles() whose commit fails reports the error of that commit,
// not an older one that versions_->io_status() still holds. The older,
// non-retryable error comes from a DropColumnFamily() that sets no background
// error, and would make the retryable failure of the commit fatal.
TEST_F(DBErrorHandlingFSTest, CompactFilesReportsItsOwnCommitError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.max_bgerror_resume_count = 0;
  IOStatus non_retryable = IOStatus::IOError("Non-retryable IO Error");
  IOStatus retryable = IOStatus::IOError("Retryable IO Error");
  retryable.SetRetryable(true);
  std::atomic<const IOStatus*> fail_manifest_write{nullptr};
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AfterSyncManifest", [&](void* arg) {
        if (const IOStatus* error = fail_manifest_write.exchange(nullptr)) {
          *static_cast<IOStatus*>(arg) = *error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  for (bool allow_trivial_move : {false, true}) {
    SCOPED_TRACE("allow_trivial_move=" + std::to_string(allow_trivial_move));
    DestroyAndReopen(options);
    CreateAndReopenWithCF({"pikachu"}, options);
    ASSERT_OK(Put(Key(0), "val0"));
    ASSERT_OK(Flush());
    ColumnFamilyMetaData cf_meta;
    db_->GetColumnFamilyMetaData(&cf_meta);
    ASSERT_EQ(1U, cf_meta.levels[0].files.size());

    fail_manifest_write.store(&non_retryable);
    ASSERT_EQ(Status::Code::kIOError,
              db_->DropColumnFamily(handles_[1]).code());
    ASSERT_OK(dbfull()->TEST_GetBGError());

    fail_manifest_write.store(&retryable);
    CompactionOptions compact_options;
    compact_options.allow_trivial_move = allow_trivial_move;
    Status s = dbfull()->CompactFiles(compact_options,
                                      {cf_meta.levels[0].files[0].name},
                                      /*output_level=*/1);
    ASSERT_EQ(Status::Code::kIOError, s.code());

    Status bg_error = dbfull()->TEST_GetBGError();
    ASSERT_EQ(Status::Severity::kHardError, bg_error.severity())
        << bg_error.ToString();
    ASSERT_OK(dbfull()->Resume());
    ASSERT_EQ("val0", Get(Key(0)));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBErrorHandlingFSTest, CompactionWriteRetryableErrorAutoRecover) {
  // In this test, in the first round of compaction, the FS is set to error.
  // So the first compaction fails due to retryable IO error and it is mapped
  // to soft error. Then, compaction is rescheduled, in the second round of
  // compaction, the FS is set to active and compaction is successful, so
  // the test will hit the CompactionJob::FinishCompactionOutputFile1 sync
  // point.
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  Status s;
  std::atomic<bool> fail_first(false);
  std::atomic<bool> fail_second(true);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(0), "va;"));
  ASSERT_OK(Put(Key(2), "va;"));
  s = Flush();
  ASSERT_OK(s);

  listener->OverrideBGError(Status(error_msg, Status::Severity::kHardError));
  listener->EnableAutoRecovery(false);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"},
       {"CompactionJob::FinishCompactionOutputFile1",
        "CompactionWriteRetryableErrorAutoRecover0"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:Start",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) { fail_first.store(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::OpenCompactionOutputFile", [&](void*) {
        if (fail_first.load() && fail_second.load()) {
          fault_fs_->SetFilesystemActive(false, error_msg);
          fail_second.store(false);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_OK(s);
  TEST_SYNC_POINT("CompactionWriteRetryableErrorAutoRecover0");
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, WALWriteRetryableErrorAutoRecover1) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;
  Random rnd(301);

  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  // For the first batch, write is successful, require sync
  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  // For the second batch, the first 2 file Append are successful, then the
  // following Append fails due to file system retryable IOError.
  {
    WriteBatch batch;
    int write_error = 0;

    for (auto i = 100; i < 200; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
        {{"WALWriteErrorDone", "RecoverFromRetryableBGIOError:BeforeStart"},
         {"RecoverFromRetryableBGIOError:BeforeResume0", "WALWriteError1:0"},
         {"WALWriteError1:1", "RecoverFromRetryableBGIOError:BeforeResume1"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess", "WALWriteError1:2"}});

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false, error_msg);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    s = dbfull()->Write(wopts, &batch);
    ASSERT_EQ(true, s.IsIOError());
    TEST_SYNC_POINT("WALWriteErrorDone");

    TEST_SYNC_POINT("WALWriteError1:0");
    fault_fs_->SetFilesystemActive(true);
    SyncPoint::GetInstance()->ClearAllCallBacks();
    TEST_SYNC_POINT("WALWriteError1:1");
    TEST_SYNC_POINT("WALWriteError1:2");
  }
  SyncPoint::GetInstance()->DisableProcessing();

  // Data in corrupted WAL are not stored
  for (auto i = 0; i < 199; ++i) {
    if (i < 100) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }

  // Resume and write a new batch, should be in the WAL
  {
    WriteBatch batch;

    for (auto i = 200; i < 300; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  Reopen(options);
  for (auto i = 0; i < 300; ++i) {
    if (i < 100 || i >= 200) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }
  Close();
}

TEST_F(DBErrorHandlingFSTest, WALWriteRetryableErrorAutoRecover2) {
  // Fail the first recover and try second time.
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;
  Random rnd(301);

  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  // For the first batch, write is successful, require sync
  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  // For the second batch, the first 2 file Append are successful, then the
  // following Append fails due to file system retryable IOError.
  {
    WriteBatch batch;
    int write_error = 0;

    for (auto i = 100; i < 200; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
        {{"RecoverFromRetryableBGIOError:BeforeWait0", "WALWriteError2:0"},
         {"WALWriteError2:1", "RecoverFromRetryableBGIOError:BeforeWait1"},
         {"RecoverFromRetryableBGIOError:RecoverSuccess", "WALWriteError2:2"}});

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false, error_msg);
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    s = dbfull()->Write(wopts, &batch);
    ASSERT_EQ(true, s.IsIOError());

    TEST_SYNC_POINT("WALWriteError2:0");
    fault_fs_->SetFilesystemActive(true);
    SyncPoint::GetInstance()->ClearAllCallBacks();
    TEST_SYNC_POINT("WALWriteError2:1");
    TEST_SYNC_POINT("WALWriteError2:2");
  }
  SyncPoint::GetInstance()->DisableProcessing();

  // Data in corrupted WAL are not stored
  for (auto i = 0; i < 199; ++i) {
    if (i < 100) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }

  // Resume and write a new batch, should be in the WAL
  {
    WriteBatch batch;

    for (auto i = 200; i < 300; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  Reopen(options);
  for (auto i = 0; i < 300; ++i) {
    if (i < 100 || i >= 200) {
      ASSERT_NE(Get(Key(i)), "NOT_FOUND");
    } else {
      ASSERT_EQ(Get(Key(i)), "NOT_FOUND");
    }
  }
  Close();
}

TEST_F(DBErrorHandlingFSTest, FileScopedWALWriteErrorReplacesFailedWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  CreateAndReopenWithCF({"one", "empty"}, options);
  ASSERT_OK(db_->DisableFileDeletions());

  ASSERT_OK(Put(0, "accepted-before-error", "value-default"));
  ASSERT_OK(Put(1, "accepted-before-error", "value-one"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::atomic<bool> injected{false};
  std::atomic<bool> abandoned{false};
  std::atomic<bool> skipped_failed_wal_sync{false};
  std::atomic<bool> synced_failed_wal{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedWALWriteError:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedWALWriteError:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError(
              "injected file-scoped WAL error after complete append");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:SkipFailedWAL", [&](void* arg) {
        if (*static_cast<uint64_t*>(arg) == failed_wal) {
          skipped_failed_wal_sync.store(true);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:BeforeSyncWAL", [&](void* arg) {
        auto* writer = static_cast<log::Writer*>(arg);
        if (writer->get_log_number() == failed_wal) {
          synced_failed_wal.store(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteBatch failed_batch;
  ASSERT_OK(failed_batch.Put(handles_[0], "failed", "default-value"));
  ASSERT_OK(failed_batch.Put(handles_[1], "failed", "one-value"));
  Status write_status = db_->Write(WriteOptions(), &failed_batch);
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_FALSE(write_status.IsTryAgain()) << write_status.ToString();
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());
  ASSERT_EQ("NOT_FOUND", Get(0, "failed"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));

  Status fenced_write = Put(0, "while-recovering", "value");
  ASSERT_TRUE(fenced_write.IsIOError()) << fenced_write.ToString();

  TEST_SYNC_POINT("FileScopedWALWriteError:AllowRecovery");
  TEST_SYNC_POINT("FileScopedWALWriteError:RecoveryDone");
  ASSERT_TRUE(abandoned.load());
  ASSERT_TRUE(skipped_failed_wal_sync.load());
  ASSERT_FALSE(synced_failed_wal.load());

  ASSERT_OK(db_->SyncWAL());
  ASSERT_FALSE(synced_failed_wal.load());
  ASSERT_OK(db_->EnableFileDeletions());

  for (ColumnFamilyHandle* handle : handles_) {
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle)->cfd();
    ASSERT_GT(cfd->GetLogNumber(), failed_wal);
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_EQ("value-default", Get(0, "accepted-before-error"));
  ASSERT_EQ("value-one", Get(1, "accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get(0, "failed"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  ASSERT_OK(Put(0, "accepted-after-recovery", "value2-default"));
  ASSERT_OK(Put(1, "accepted-after-recovery", "value2-one"));

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "one", "empty"}, options);
  ASSERT_EQ("value-default", Get(0, "accepted-before-error"));
  ASSERT_EQ("value-one", Get(1, "accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get(0, "failed"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  ASSERT_EQ("value2-default", Get(0, "accepted-after-recovery"));
  ASSERT_EQ("value2-one", Get(1, "accepted-after-recovery"));
}

// LockWAL() freezes the latest sequence number and current WAL. Automatic
// recovery from a file-scoped WAL write error reserves the failed write's
// sequence numbers and replaces the WAL, so it must wait for UnlockWAL().
TEST_F(DBErrorHandlingFSTest, FileScopedWALWriteErrorRecoveryWaitsForLockWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("accepted-before-error", "value"));

  std::atomic<bool> injected{false};
  std::atomic<bool> recovery_waiting_for_unlock{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedWALWriteErrorLockWAL:Locked",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedWALWriteErrorLockWAL:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError("injected file-scoped WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ResumeImpl:WaitForUnlockWAL",
      [&](void*) { recovery_waiting_for_unlock.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_TRUE(Put("failed", "value").IsIOError());
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  ASSERT_OK(db_->LockWAL());
  const SequenceNumber locked_seqno = db_->GetLatestSequenceNumber();
  const uint64_t locked_wal = dbfull()->TEST_GetCurrentLogNumber();
  TEST_SYNC_POINT("FileScopedWALWriteErrorLockWAL:Locked");

  // Without the fix, recovery bumps the latest sequence number right away.
  for (int i = 0; i < 1000 && !recovery_waiting_for_unlock.load() &&
                  db_->GetLatestSequenceNumber() == locked_seqno;
       ++i) {
    env_->SleepForMicroseconds(1000);
  }
  EXPECT_EQ(locked_seqno, db_->GetLatestSequenceNumber());
  EXPECT_EQ(locked_wal, dbfull()->TEST_GetCurrentLogNumber());
  EXPECT_TRUE(recovery_waiting_for_unlock.load());
  ASSERT_OK(db_->UnlockWAL());

  TEST_SYNC_POINT("FileScopedWALWriteErrorLockWAL:RecoveryDone");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(db_->GetLatestSequenceNumber(), locked_seqno);
  ASSERT_NE(locked_wal, dbfull()->TEST_GetCurrentLogNumber());
  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  ASSERT_EQ("value", Get("accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
}

// Recovery releases the DB mutex while it waits for in-flight background work.
// A LockWAL() taken in that window must still block the sequence reservation.
TEST_F(DBErrorHandlingFSTest,
       FileScopedWALWriteErrorRecoveryRechecksLockWALAfterBackgroundWork) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  options.level0_file_num_compaction_trigger = 2;
  DestroyAndReopen(options);

  ASSERT_OK(Put("accepted-before-error", "value"));

  std::atomic<bool> inject{false};
  std::atomic<bool> compaction_blocked{false};
  std::atomic<bool> recovery_reached_wait{false};
  std::atomic<bool> recovery_decided{false};
  std::atomic<bool> recovery_waited_for_unlock{false};
  std::promise<void> compaction_started;
  std::promise<void> release_compaction;
  std::shared_future<void> release_compaction_future =
      release_compaction.get_future().share();
  std::promise<void> recovery_at_wait;
  std::promise<void> recovery_decision;
  std::atomic<bool> compaction_released{false};
  // Release the blocked compaction on every exit path, including a failed
  // assertion, so closing the DB does not hang.
  Defer release_compaction_on_exit([&]() {
    if (!compaction_released.exchange(true)) {
      release_compaction.set_value();
    }
  });

  SyncPoint::GetInstance()->LoadDependency(
      {{"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedWALWriteErrorLockWALRecheck:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Run():Start", [&, release_compaction_future](void*) {
        if (!compaction_blocked.exchange(true)) {
          compaction_started.set_value();
          release_compaction_future.wait();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (inject.exchange(false)) {
          IOStatus error = IOStatus::IOError("injected file-scoped WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ResumeImpl:BeforeWaitForBackgroundWork", [&](void*) {
        if (!recovery_reached_wait.exchange(true)) {
          recovery_at_wait.set_value();
        }
      });
  // Recovery either waits for UnlockWAL() (fixed) or proceeds past the
  // sequence reservation to the recovery flush (bug).
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ResumeImpl:WaitForUnlockWAL", [&](void*) {
        recovery_waited_for_unlock.store(true);
        if (!recovery_decided.exchange(true)) {
          recovery_decision.set_value();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::FlushAllColumnFamilies:BeforeAtomicFlushMemTables", [&](void*) {
        if (!recovery_decided.exchange(true)) {
          recovery_decision.set_value();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  // Keep a real compaction in flight so recovery's WaitForBackgroundWork()
  // releases the DB mutex.
  ASSERT_OK(Put("key", "v1"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("key", "v2"));
  ASSERT_OK(Flush());
  compaction_started.get_future().wait();

  inject.store(true);
  Status s = Put("failed", "value");
  ASSERT_TRUE(s.IsIOError()) << s.ToString();
  recovery_at_wait.get_future().wait();

  // Recovery has passed its first LockWAL() check. LockWAL() gets the DB mutex
  // only once WaitForBackgroundWork() releases it.
  s = db_->LockWAL();
  const SequenceNumber locked_seqno = db_->GetLatestSequenceNumber();
  if (!compaction_released.exchange(true)) {
    release_compaction.set_value();
  }
  ASSERT_OK(s);
  recovery_decision.get_future().wait();

  EXPECT_EQ(locked_seqno, db_->GetLatestSequenceNumber());
  EXPECT_TRUE(recovery_waited_for_unlock.load());
  ASSERT_OK(db_->UnlockWAL());

  TEST_SYNC_POINT("FileScopedWALWriteErrorLockWALRecheck:RecoveryDone");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_GT(db_->GetLatestSequenceNumber(), locked_seqno);
  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  ASSERT_EQ("value", Get("accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
  ASSERT_EQ("v2", Get("key"));
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALRecoveryUsesAndReplenishesAsyncPrecreatedWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.async_wal_precreate = true;
  options.recycle_log_file_num = 0;
  options.statistics = CreateDBStatistics();

  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkAsyncWALPrecreate:Done",
        "AsyncWALRecovery:InitialPrecreateDone"}});
  SyncPoint::GetInstance()->EnableProcessing();
  DestroyAndReopen(options);
  TEST_SYNC_POINT("AsyncWALRecovery:InitialPrecreateDone");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("accepted-before-error", "value"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"AsyncWALRecovery:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "AsyncWALRecovery:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError(
              "injected file-scoped WAL error after complete append");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  TEST_SYNC_POINT("AsyncWALRecovery:AllowRecovery");
  TEST_SYNC_POINT("AsyncWALRecovery:RecoveryDone");

  ASSERT_GT(dbfull()->TEST_GetCurrentLogNumber(), failed_wal);
  ASSERT_EQ(1, options.statistics->getTickerCount(WAL_PRECREATE_HIT));
  ASSERT_EQ(0, options.statistics->getTickerCount(WAL_PRECREATE_MISS));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_EQ(2, options.statistics->getTickerCount(WAL_PRECREATE_HIT));
  ASSERT_EQ(0, options.statistics->getTickerCount(WAL_PRECREATE_MISS));

  Reopen(options);
  ASSERT_EQ("value", Get("accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedAsyncWALStartErrorDoesNotQuarantineCurrentWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 0;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.async_wal_precreate = true;
  options.recycle_log_file_num = 0;
  options.statistics = CreateDBStatistics();

  SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::BGWorkAsyncWALPrecreate:Done",
        "AsyncWALStartError:InitialPrecreateDone"}});
  SyncPoint::GetInstance()->EnableProcessing();
  DestroyAndReopen(options);
  TEST_SYNC_POINT("AsyncWALStartError:InitialPrecreateDone");
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("before", "value-before"));
  const uint64_t current_wal = dbfull()->TEST_GetCurrentLogNumber();
  std::atomic<bool> injected{false};
  std::atomic<bool> abandoned{false};
  std::vector<DBRecoverContext> recovery_contexts;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::StartWALFile:AfterCompressionTypeRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected file-scoped new WAL start error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->SetCallBack(
      "ErrorHandler::RecoverFromBGError:Context", [&](void* arg) {
        recovery_contexts.push_back(*static_cast<DBRecoverContext*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status switch_status = dbfull()->TEST_SwitchMemtable();
  ASSERT_TRUE(switch_status.IsIOError()) << switch_status.ToString();
  ASSERT_EQ(current_wal, dbfull()->TEST_GetCurrentLogNumber());
  ASSERT_EQ(1, options.statistics->getTickerCount(WAL_PRECREATE_HIT));

  ASSERT_OK(dbfull()->Resume());
  ASSERT_EQ(1, recovery_contexts.size());
  ASSERT_EQ(0, recovery_contexts[0].failed_wal_number);
  ASSERT_FALSE(abandoned.load());
  ASSERT_GT(dbfull()->TEST_GetCurrentLogNumber(), current_wal);
  ASSERT_EQ(1, options.statistics->getTickerCount(WAL_PRECREATE_MISS));

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({});
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("after", "value-after"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_EQ(2, options.statistics->getTickerCount(WAL_PRECREATE_HIT));
  ASSERT_EQ(1, options.statistics->getTickerCount(WAL_PRECREATE_MISS));

  Reopen(options);
  ASSERT_EQ("value-before", Get("before"));
  ASSERT_EQ("value-after", Get("after"));
}

TEST_F(DBErrorHandlingFSTest, FileScopedWALNoSpacePreservesRecoveryContext) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 0;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  listener->EnableAutoRecovery(false);
  CreateAndReopenWithCF({"one", "empty"}, options);

  ASSERT_OK(Put(0, "accepted-before-error", "value-default"));
  ASSERT_OK(Put(1, "accepted-before-error", "value-one"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::atomic<bool> injected{false};
  std::atomic<bool> abandoned{false};
  std::vector<DBRecoverContext> recovery_contexts;
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::NoSpace(
              "injected file-scoped WAL no-space error after complete append");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->SetCallBack(
      "ErrorHandler::RecoverFromBGError:Context", [&](void* arg) {
        recovery_contexts.push_back(*static_cast<DBRecoverContext*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteBatch failed_batch;
  ASSERT_OK(failed_batch.Put(handles_[0], "failed", "default-value"));
  ASSERT_OK(failed_batch.Put(handles_[1], "failed", "one-value"));
  Status write_status = db_->Write(WriteOptions(), &failed_batch);
  ASSERT_TRUE(write_status.IsNoSpace()) << write_status.ToString();
  ASSERT_FALSE(abandoned.load());

  ASSERT_OK(dbfull()->Resume());
  ASSERT_TRUE(abandoned.load());
  ASSERT_EQ(1, recovery_contexts.size());
  ASSERT_EQ(failed_wal, recovery_contexts[0].failed_wal_number);

  IOStatus unrelated_error = IOStatus::IOError("unrelated retryable error");
  unrelated_error.SetRetryable(true);
  dbfull()->TEST_SetBGError(unrelated_error,
                            BackgroundErrorReason::kFlushNoWAL);
  ASSERT_OK(dbfull()->Resume());
  ASSERT_EQ(2, recovery_contexts.size());
  ASSERT_EQ(0, recovery_contexts[1].failed_wal_number);
  ASSERT_EQ(0, recovery_contexts[1].failed_wal_sequence);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  for (ColumnFamilyHandle* handle : handles_) {
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle)->cfd();
    ASSERT_GT(cfd->GetLogNumber(), failed_wal);
  }
  ASSERT_EQ("value-default", Get(0, "accepted-before-error"));
  ASSERT_EQ("value-one", Get(1, "accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get(0, "failed"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  ASSERT_OK(Put(0, "accepted-after-recovery", "value2-default"));

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "one", "empty"}, options);
  ASSERT_EQ("value-default", Get(0, "accepted-before-error"));
  ASSERT_EQ("value-one", Get(1, "accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get(0, "failed"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  ASSERT_EQ("value2-default", Get(0, "accepted-after-recovery"));
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALWriteErrorReservesIndeterminateSequence) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "value-before"));
  const SequenceNumber before = db_->GetLatestSequenceNumber();
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(0, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(before, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedSequence:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedSequence:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError(
              "injected file-scoped error after complete append");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteBatch failed_batch;
  ASSERT_OK(failed_batch.Put("failed-1", "value-failed-1"));
  ASSERT_OK(failed_batch.Put("failed-2", "value-failed-2"));
  Status write_status = db_->Write(WriteOptions(), &failed_batch);
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_EQ(before, db_->GetLatestSequenceNumber());
  TEST_SYNC_POINT("FileScopedSequence:AllowRecovery");
  TEST_SYNC_POINT("FileScopedSequence:RecoveryDone");
  ASSERT_EQ(before + 2, db_->GetLatestSequenceNumber());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("after", "value-after"));
  ASSERT_EQ(before + 3, db_->GetLatestSequenceNumber());

  iter->Next();
  ASSERT_FALSE(iter->Valid());
  Status iter_status = iter->status();
  ASSERT_TRUE(iter_status.IsNotFound()) << iter_status.ToString();

  std::unique_ptr<WalIterator> gap_iter;
  Status gap_status = db_->GetUpdatesSince(before + 1, &gap_iter);
  ASSERT_TRUE(gap_status.IsNotFound()) << gap_status.ToString();
  ASSERT_FALSE(gap_iter->Valid());
  Status gap_iter_status = gap_iter->status();
  ASSERT_TRUE(gap_iter_status.IsNotFound()) << gap_iter_status.ToString();

  std::unique_ptr<WalIterator> middle_of_gap_iter;
  Status middle_of_gap_status =
      db_->GetUpdatesSince(before + 2, &middle_of_gap_iter);
  ASSERT_TRUE(middle_of_gap_status.IsNotFound())
      << middle_of_gap_status.ToString();
  ASSERT_FALSE(middle_of_gap_iter->Valid());
  Status middle_of_gap_iter_status = middle_of_gap_iter->status();
  ASSERT_TRUE(middle_of_gap_iter_status.IsNotFound())
      << middle_of_gap_iter_status.ToString();

  std::unique_ptr<WalIterator> after_iter;
  ASSERT_OK(db_->GetUpdatesSince(before + 3, &after_iter));
  ASSERT_TRUE(after_iter->Valid());
  ASSERT_EQ(before + 3, after_iter->GetBatch().sequence);
  ASSERT_OK(after_iter->status());

  Reopen(options);
  ASSERT_EQ("value-before", Get("before"));
  ASSERT_EQ("NOT_FOUND", Get("failed-1"));
  ASSERT_EQ("NOT_FOUND", Get("failed-2"));
  ASSERT_EQ("value-after", Get("after"));
  ASSERT_EQ(before + 3, db_->GetLatestSequenceNumber());
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALGapAfterIteratorSnapshotReturnsTryAgain) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("iterator-prefix", "value-prefix"));
  const SequenceNumber prefix_sequence = db_->GetLatestSequenceNumber();
  std::unique_ptr<WalIterator> old_iter;
  ASSERT_OK(db_->GetUpdatesSince(prefix_sequence, &old_iter));
  ASSERT_TRUE(old_iter->Valid());
  ASSERT_EQ(prefix_sequence, old_iter->GetBatch().sequence);

  ASSERT_OK(dbfull()->TEST_SwitchWAL());
  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"IteratorSnapshotGap:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "IteratorSnapshotGap:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected file-scoped error in later WAL");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value-failed");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  TEST_SYNC_POINT("IteratorSnapshotGap:AllowRecovery");
  TEST_SYNC_POINT("IteratorSnapshotGap:RecoveryDone");
  ASSERT_EQ(prefix_sequence + 1, db_->GetLatestSequenceNumber());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  old_iter->Next();
  ASSERT_FALSE(old_iter->Valid());
  Status old_iter_status = old_iter->status();
  ASSERT_TRUE(old_iter_status.IsTryAgain()) << old_iter_status.ToString();

  std::unique_ptr<WalIterator> new_iter;
  Status new_iter_status = db_->GetUpdatesSince(prefix_sequence + 1, &new_iter);
  ASSERT_TRUE(new_iter_status.IsNotFound()) << new_iter_status.ToString();
  ASSERT_FALSE(new_iter->Valid());
  Status new_iter_terminal_status = new_iter->status();
  ASSERT_TRUE(new_iter_terminal_status.IsNotFound())
      << new_iter_terminal_status.ToString();

  Reopen(options);
  ASSERT_EQ("value-prefix", Get("iterator-prefix"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
}

TEST_F(DBErrorHandlingFSTest,
       GenericWALWriteErrorDoesNotInstallFileScopedSequenceGap) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  CreateAndReopenWithCF({"idle"}, options);

  ASSERT_OK(Put(0, "before", "value-before"));
  const SequenceNumber before = db_->GetLatestSequenceNumber();
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"GenericWALSequence:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "GenericWALSequence:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected generic error after complete append");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put(1, "failed", "value-failed");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  TEST_SYNC_POINT("GenericWALSequence:AllowRecovery");
  TEST_SYNC_POINT("GenericWALSequence:RecoveryDone");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_EQ(before, db_->GetLatestSequenceNumber());
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  auto* idle_cfd = static_cast<ColumnFamilyHandleImpl*>(handles_[1])->cfd();
  ASSERT_GT(idle_cfd->GetLogNumber(), failed_wal);

  ASSERT_OK(Put(0, "after", "value-after"));
  ASSERT_EQ(before + 1, db_->GetLatestSequenceNumber());
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(before + 1, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(before + 1, iter->GetBatch().sequence);

  ReopenWithColumnFamilies({kDefaultColumnFamilyName, "idle"}, options);
  ASSERT_EQ("value-before", Get(0, "before"));
  ASSERT_EQ("value-after", Get(0, "after"));
  ASSERT_EQ("NOT_FOUND", Get(1, "failed"));
  ASSERT_EQ(before + 1, db_->GetLatestSequenceNumber());
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALRecoveryMergesConcurrentIndeterminateSequence) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "value-before"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::future<Status> failed_write;
  // Disable SyncPoint processing before joining failed_write during unwinding.
  // Otherwise an assertion failure can leave the writer blocked at
  // ConcurrentWALSequence:AllowWriteError.
  struct SyncPointDisabler {
    ~SyncPointDisabler() { SyncPoint::GetInstance()->DisableProcessing(); }
  } sync_point_disabler;

  SyncPoint::GetInstance()->LoadDependency(
      {{"ConcurrentWALSequence:AllowInitialFlush", "DBImpl::BGWorkFlush"},
       {"ConcurrentWALSequence:WriteErrorReady",
        "ConcurrentWALSequence:StartSync"},
       {"ConcurrentWALSequence:SyncErrorRecorded",
        "ConcurrentWALSequence:AllowWriteError"},
       {"ConcurrentWALSequence:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "ConcurrentWALSequence:RecoveryDone"}});
  SyncPoint::GetInstance()->EnableProcessing();

  // Keep the flush triggered by the WAL switch from making failed_wal
  // obsolete before the concurrent SyncWAL() can inject its error.
  ASSERT_OK(dbfull()->TEST_SwitchWAL());
  ASSERT_OK(Put("iterator-anchor", "value-anchor"));
  const SequenceNumber before = db_->GetLatestSequenceNumber();

  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(before, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(before, iter->GetBatch().sequence);

  std::atomic<bool> injected_write_error{false};
  std::atomic<bool> injected_sync_error{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected_write_error.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected concurrent retryable WAL error");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:BeforeWALIOStatusCheck", [&](void*) {
        TEST_SYNC_POINT("ConcurrentWALSequence:WriteErrorReady");
        TEST_SYNC_POINT("ConcurrentWALSequence:AllowWriteError");
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:AfterSyncWAL", [&](void* arg) {
        auto* wal_and_status =
            static_cast<std::pair<log::Writer*, IOStatus*>*>(arg);
        if (wal_and_status->first->get_log_number() == failed_wal &&
            !injected_sync_error.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected older file-scoped WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *wal_and_status->second = error;
        }
      });
  failed_write = std::async(std::launch::async,
                            [&] { return Put("failed", "value-failed"); });

  TEST_SYNC_POINT("ConcurrentWALSequence:StartSync");
  Status sync_status = db_->SyncWAL();
  TEST_SYNC_POINT("ConcurrentWALSequence:SyncErrorRecorded");
  TEST_SYNC_POINT("ConcurrentWALSequence:AllowInitialFlush");

  Status write_status = failed_write.get();
  if (write_status.IsIOError()) {
    TEST_SYNC_POINT("ConcurrentWALSequence:AllowRecovery");
    TEST_SYNC_POINT("ConcurrentWALSequence:RecoveryDone");
  } else {
    // Recovery is not expected without the injected write error. Wake any
    // remaining SyncPoint waiters before reporting the failed expectation.
    SyncPoint::GetInstance()->DisableProcessing();
  }

  ASSERT_TRUE(sync_status.IsIOError()) << sync_status.ToString();
  ASSERT_TRUE(injected_sync_error.load());
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_EQ(before + 1, db_->GetLatestSequenceNumber());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("after", "value-after"));
  ASSERT_EQ(before + 2, db_->GetLatestSequenceNumber());

  iter->Next();
  ASSERT_FALSE(iter->Valid());
  Status iter_status = iter->status();
  ASSERT_TRUE(iter_status.IsNotFound()) << iter_status.ToString();

  std::unique_ptr<WalIterator> after_iter;
  ASSERT_OK(db_->GetUpdatesSince(before + 2, &after_iter));
  ASSERT_TRUE(after_iter->Valid());
  ASSERT_EQ(before + 2, after_iter->GetBatch().sequence);
  ASSERT_OK(after_iter->status());

  Reopen(options);
  ASSERT_EQ("value-before", Get("before"));
  ASSERT_EQ("value-anchor", Get("iterator-anchor"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value-after", Get("after"));
  ASSERT_EQ(before + 2, db_->GetLatestSequenceNumber());
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALRecoveryQuarantinesConcurrentSyncWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  options.background_close_inactive_wals = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "value-before"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();
  IOStatus injected_error =
      IOStatus::IOError("injected file-scoped WAL append error");
  injected_error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
  injected_error.SetRetryable(true);

  std::atomic<bool> inject_write_error{true};
  std::atomic<int> underlying_sync_calls{0};
  std::atomic<bool> skipped_failed_wal{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"ConcurrentSyncWAL:WriteErrorReady", "ConcurrentSyncWAL:StartSync"},
       {"ConcurrentSyncWAL:SyncFinished", "ConcurrentSyncWAL:AllowWriteError"},
       {"ConcurrentSyncWAL:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "ConcurrentSyncWAL:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
        if (inject_write_error.exchange(false)) {
          fault_fs_->SetFilesystemActive(false, injected_error);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:BeforeWALIOStatusCheck", [&](void*) {
        TEST_SYNC_POINT("ConcurrentSyncWAL:WriteErrorReady");
        TEST_SYNC_POINT("ConcurrentSyncWAL:AllowWriteError");
      });
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::SyncWithoutFlush:1",
      [&](void*) { underlying_sync_calls.fetch_add(1); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:SkipFailedWAL", [&](void* arg) {
        if (*static_cast<uint64_t*>(arg) == failed_wal) {
          skipped_failed_wal.store(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteOptions sync_write;
  sync_write.sync = true;
  auto failed_write = std::async(std::launch::async, [&] {
    return db_->Put(sync_write, "failed", "value-failed");
  });
  TEST_SYNC_POINT("ConcurrentSyncWAL:StartSync");
  fault_fs_->SetFilesystemActive(true);

  Status concurrent_sync = db_->SyncWAL();
  ASSERT_TRUE(concurrent_sync.IsIOError()) << concurrent_sync.ToString();
  ASSERT_EQ(0, underlying_sync_calls.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  TEST_SYNC_POINT("ConcurrentSyncWAL:SyncFinished");

  Status write_status = failed_write.get();
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_EQ(Status::Severity::kHardError,
            dbfull()->TEST_GetBGError().severity());

  Status quarantined_sync = db_->SyncWAL();
  ASSERT_TRUE(quarantined_sync.IsIOError()) << quarantined_sync.ToString();
  ASSERT_EQ(Status::Severity::kHardError, quarantined_sync.severity());
  ASSERT_TRUE(skipped_failed_wal.load());
  ASSERT_EQ(0, underlying_sync_calls.load());

  TEST_SYNC_POINT("ConcurrentSyncWAL:AllowRecovery");
  TEST_SYNC_POINT("ConcurrentSyncWAL:RecoveryDone");

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(Put("after", "value-after"));
  Reopen(options);
  ASSERT_EQ("value-before", Get("before"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value-after", Get("after"));
}

TEST_F(DBErrorHandlingFSTest,
       SyncWALCachedErrorResetsWriterWithoutParanoidChecks) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = false;
  options.avoid_flush_during_shutdown = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("before", "value-before"));

  IOStatus injected_error = IOStatus::IOError("injected WAL append error");
  std::atomic<bool> inject_write_error{true};
  std::atomic<int> underlying_sync_calls{0};
  SyncPoint::GetInstance()->LoadDependency(
      {{"NonParanoidCachedError:WriteErrorReady",
        "NonParanoidCachedError:StartSync"},
       {"NonParanoidCachedError:SyncFinished",
        "NonParanoidCachedError:AllowWriteError"}});
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
        if (inject_write_error.exchange(false)) {
          fault_fs_->SetFilesystemActive(false, injected_error);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:BeforeWALIOStatusCheck", [&](void*) {
        TEST_SYNC_POINT("NonParanoidCachedError:WriteErrorReady");
        TEST_SYNC_POINT("NonParanoidCachedError:AllowWriteError");
      });
  SyncPoint::GetInstance()->SetCallBack(
      "WritableFileWriter::SyncWithoutFlush:1",
      [&](void*) { underlying_sync_calls.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();

  WriteOptions sync_write;
  sync_write.sync = true;
  auto failed_write = std::async(std::launch::async, [&] {
    return db_->Put(sync_write, "failed", "value-failed");
  });
  // This guard is declared after the future so it disables SyncPoints before
  // the future destructor joins the blocked writer during assertion unwinding.
  struct SyncPointDisabler {
    ~SyncPointDisabler() { SyncPoint::GetInstance()->DisableProcessing(); }
  } sync_point_disabler;

  TEST_SYNC_POINT("NonParanoidCachedError:StartSync");
  fault_fs_->SetFilesystemActive(true);

  Status cached_sync = db_->SyncWAL();
  const int calls_after_cached_sync = underlying_sync_calls.load();
  Status retried_sync = db_->SyncWAL();
  const int calls_after_retried_sync = underlying_sync_calls.load();
  TEST_SYNC_POINT("NonParanoidCachedError:SyncFinished");
  Status write_status = failed_write.get();

  ASSERT_TRUE(cached_sync.IsIOError()) << cached_sync.ToString();
  ASSERT_EQ(0, calls_after_cached_sync);
  ASSERT_OK(retried_sync);
  ASSERT_EQ(1, calls_after_retried_sync);
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_OK(dbfull()->TEST_GetBGError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(Put("after", "value-after"));
}

TEST_F(DBErrorHandlingFSTest, FileScopedErrorReplacesEmptyCurrentWAL) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);

  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();
  std::atomic<bool> injected{false};
  std::atomic<bool> abandoned{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedEmptyWAL:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedEmptyWAL:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterMaybeAddUserDefinedTimestampSizeRecord",
      [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected file-scoped empty WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  TEST_SYNC_POINT("FileScopedEmptyWAL:AllowRecovery");
  TEST_SYNC_POINT("FileScopedEmptyWAL:RecoveryDone");

  ASSERT_TRUE(abandoned.load());
  ASSERT_GT(dbfull()->TEST_GetCurrentLogNumber(), failed_wal);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  Reopen(options);
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
}

TEST_F(DBErrorHandlingFSTest, FileScopedErrorOnOlderWALSkipsExactWriter) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);

  options.env->SetBackgroundThreads(1, Env::Priority::HIGH);
  test::SleepingBackgroundTask sleeping_task;
  options.env->Schedule(&test::SleepingBackgroundTask::DoSleepTask,
                        &sleeping_task, Env::Priority::HIGH);
  sleeping_task.WaitUntilSleeping();

  ASSERT_OK(Put("accepted-before-error", "value"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();
  std::atomic<int> failed_wal_sync_attempts{0};
  std::atomic<uint64_t> first_synced_wal{0};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedOlderWAL:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedOlderWAL:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:AfterSyncWAL", [&](void* arg) {
        auto* wal_and_status =
            static_cast<std::pair<log::Writer*, IOStatus*>*>(arg);
        auto* writer = wal_and_status->first;
        if (failed_wal_sync_attempts.fetch_add(1) == 0) {
          first_synced_wal.store(writer->get_log_number());
          IOStatus error = IOStatus::IOError("older WAL is poisoned");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *wal_and_status->second = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(dbfull()->TEST_SwitchWAL());
  const uint64_t current_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(current_wal, failed_wal);
  Status sync_status = db_->SyncWAL();
  ASSERT_TRUE(sync_status.IsIOError()) << sync_status.ToString();
  ASSERT_EQ(1, failed_wal_sync_attempts.load());
  ASSERT_EQ(failed_wal, first_synced_wal.load());
  sleeping_task.WakeUp();
  sleeping_task.WaitUntilDone();
  TEST_SYNC_POINT("FileScopedOlderWAL:AllowRecovery");
  TEST_SYNC_POINT("FileScopedOlderWAL:RecoveryDone");

  ASSERT_EQ(1, failed_wal_sync_attempts.load());
  ASSERT_EQ(current_wal, dbfull()->TEST_GetCurrentLogNumber());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  Reopen(options);
  ASSERT_EQ("value", Get("accepted-before-error"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
}

TEST_F(DBErrorHandlingFSTest,
       SyncWALPersistsLaterTrackedWALBeforeReturningBackgroundError) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 0;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = true;
  options.background_close_inactive_wals = false;
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);

  ASSERT_OK(Put("failed-wal", "value"));
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("later-wal", "value"));
  const uint64_t later_wal = dbfull()->TEST_GetCurrentLogNumber();
  ASSERT_GT(later_wal, failed_wal);
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  std::atomic<bool> injected{false};
  std::atomic<int> manifest_writes{0};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SyncWalImpl:AfterSyncWAL", [&](void* arg) {
        auto* wal_and_status =
            static_cast<std::pair<log::Writer*, IOStatus*>*>(arg);
        if (wal_and_status->first->get_log_number() == failed_wal &&
            !injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected older file-scoped WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *wal_and_status->second = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::ProcessManifestWrites:AddRecord",
      [&](void*) { manifest_writes.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();

  Status first_sync = db_->SyncWAL();
  ASSERT_TRUE(first_sync.IsIOError()) << first_sync.ToString();
  ASSERT_TRUE(injected.load());
  ASSERT_EQ(0, manifest_writes.exchange(0));

  Status quarantined_sync = db_->SyncWAL();
  ASSERT_TRUE(quarantined_sync.IsIOError()) << quarantined_sync.ToString();
  ASSERT_EQ(Status::Severity::kHardError, quarantined_sync.severity());
  ASSERT_EQ(1, manifest_writes.load());
  const auto& tracked_wals = dbfull()->GetVersionSet()->GetWalSet().GetWals();
  auto later_wal_entry = tracked_wals.find(later_wal);
  ASSERT_NE(tracked_wals.end(), later_wal_entry);
  ASSERT_TRUE(later_wal_entry->second.HasSyncedSize());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBErrorHandlingFSTest, RecoveryLearnsThatCurrentWALIsFileScoped) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1000;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);

  ASSERT_OK(Put("accepted-before-error", "value"));
  const SequenceNumber before = db_->GetLatestSequenceNumber();
  std::unique_ptr<WalIterator> iter;
  ASSERT_OK(db_->GetUpdatesSince(0, &iter));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(before, iter->GetBatch().sequence);
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  const uint64_t failed_wal = dbfull()->TEST_GetCurrentLogNumber();

  std::atomic<bool> injected_write_error{false};
  std::atomic<bool> failed_first_recovery{false};
  std::atomic<bool> abandoned{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedWALRetry:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"RecoverFromRetryableBGIOError:RecoverSuccess",
        "FileScopedWALRetry:RecoveryDone"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected_write_error.exchange(true)) {
          IOStatus error = IOStatus::IOError(
              "injected retryable WAL error after complete append");
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::SwitchMemtable:AfterCreateWAL", [&](void*) {
        if (!failed_first_recovery.exchange(true)) {
          IOStatus error = IOStatus::IOError("current WAL is poisoned");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          fault_fs_->SetFilesystemActive(false, error);
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "RecoverFromRetryableBGIOError:BeforeWait0",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  TEST_SYNC_POINT("FileScopedWALRetry:AllowRecovery");
  TEST_SYNC_POINT("FileScopedWALRetry:RecoveryDone");

  ASSERT_TRUE(failed_first_recovery.load());
  ASSERT_TRUE(abandoned.load());
  ASSERT_GT(dbfull()->TEST_GetCurrentLogNumber(), failed_wal);
  ASSERT_EQ(before + 1, db_->GetLatestSequenceNumber());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(Put("accepted-after-recovery", "value2"));
  ASSERT_EQ(before + 2, db_->GetLatestSequenceNumber());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  Status iter_status = iter->status();
  ASSERT_TRUE(iter_status.IsNotFound()) << iter_status.ToString();
  Reopen(options);
  ASSERT_EQ("value", Get("accepted-before-error"));
  ASSERT_EQ("NOT_FOUND", Get("failed"));
  ASSERT_EQ("value2", Get("accepted-after-recovery"));
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALWriteErrorWithManualFlushFailsClosedAsNotSupported) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.manual_wal_flush = true;
  options.max_bgerror_resume_count = 0;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);

  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected file-scoped manual WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_NOK(dbfull()->TEST_GetBGError());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  Status resume_status = dbfull()->Resume();
  ASSERT_TRUE(resume_status.IsNotSupported()) << resume_status.ToString();
  ASSERT_NOK(dbfull()->TEST_GetBGError());
  Status fenced_write = Put("while-stopped", "value");
  ASSERT_TRUE(fenced_write.IsIOError()) << fenced_write.ToString();
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALWriteErrorWithRetentionFailsClosedAsNotSupported) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.WAL_ttl_seconds = 60;
  options.max_bgerror_resume_count = 0;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = false;
  DestroyAndReopen(options);

  std::atomic<bool> injected{false};
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error =
              IOStatus::IOError("injected file-scoped retained WAL error");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  Status resume_status = dbfull()->Resume();
  ASSERT_TRUE(resume_status.IsNotSupported()) << resume_status.ToString();
  ASSERT_NOK(dbfull()->TEST_GetBGError());
  Status fenced_write = Put("while-stopped", "value");
  ASSERT_TRUE(fenced_write.IsIOError()) << fenced_write.ToString();
}

TEST_F(DBErrorHandlingFSTest,
       FileScopedWALWriteErrorFailsClosedWhenUnsupported) {
  auto listener = std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.paranoid_checks = true;
  options.max_bgerror_resume_count = 1;
  options.avoid_flush_during_shutdown = true;
  options.track_and_verify_wals_in_manifest = true;
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);

  std::atomic<bool> injected{false};
  std::atomic<bool> abandoned{false};
  SyncPoint::GetInstance()->LoadDependency(
      {{"FileScopedWALWriteErrorUnsupported:AllowRecovery",
        "RecoverFromRetryableBGIOError:BeforeStart"},
       {"NotifyOnErrorRecoveryEnd:MutexUnlocked:1",
        "FileScopedWALWriteErrorUnsupported:RecoveryStopped"}});
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteToWAL:AfterAddRecord", [&](void* arg) {
        if (!injected.exchange(true)) {
          IOStatus error = IOStatus::IOError(
              "injected file-scoped WAL error after complete append");
          error.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
          error.SetRetryable(true);
          *static_cast<IOStatus*>(arg) = error;
        }
      });
  SyncPoint::GetInstance()->SetCallBack("DBImpl::SwitchMemtable:AbandonWAL",
                                        [&](void*) { abandoned.store(true); });
  SyncPoint::GetInstance()->EnableProcessing();

  Status write_status = Put("failed", "value");
  ASSERT_TRUE(write_status.IsIOError()) << write_status.ToString();
  ASSERT_FALSE(write_status.IsTryAgain()) << write_status.ToString();
  TEST_SYNC_POINT("FileScopedWALWriteErrorUnsupported:AllowRecovery");
  TEST_SYNC_POINT("FileScopedWALWriteErrorUnsupported:RecoveryStopped");

  ASSERT_FALSE(abandoned.load());
  ASSERT_NOK(dbfull()->TEST_GetBGError());
  Status fenced_write = Put("while-stopped", "value");
  ASSERT_TRUE(fenced_write.IsIOError()) << fenced_write.ToString();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// Fail auto resume from a flush retryable error and verify that
// OnErrorRecoveryEnd listener callback is called
TEST_F(DBErrorHandlingFSTest, FlushWritRetryableErrorAbortRecovery) {
  // Activate the FS before the first resume
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 100000;  // 0.1 second
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  ASSERT_OK(Put(Key(1), "val1"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });

  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  ASSERT_EQ(listener->new_bg_error(), Status::Aborted());
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);

  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushErrorRecoveryRaceWithDBDestruction) {
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  ASSERT_OK(Put("k1", "val"));

  // Inject retryable flush error
  bool error_set = false;
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeOutputValidation", [&](void*) {
        if (error_set) {
          return;
        }
        IOStatus st = IOStatus::IOError("Injected");
        st.SetRetryable(true);
        fault_fs_->SetFilesystemActive(false, st);
        error_set = true;
      });

  port::Thread db_close_thread;
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeDeleteFile", [&](void*) {
        // Clear retryable flush error injection
        fault_fs_->SetFilesystemActive(true);

        // Coerce race between ending auto recovery in db destruction and flush
        // error recovery
        ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
            {{"PostEndAutoRecovery", "FlushJob::WriteLevel0Table"}});
        db_close_thread = port::Thread([&] { Close(); });
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status s = Flush();
  ASSERT_NOK(s);

  int placeholder = 1;
  listener->WaitForRecovery(placeholder);
  ASSERT_TRUE(listener->new_bg_error().IsShutdownInProgress());

  // Prior to the fix, the db close will crash due to the recovery thread for
  // flush error is not joined by the time of destruction.
  db_close_thread.join();

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest, FlushReadError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeOutputValidation", [&](void*) {
        IOStatus st = IOStatus::IOError();
        st.SetRetryable(true);
        st.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
        fault_fs_->SetFilesystemActive(false, st);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeDeleteFile",
      [&](void*) { fault_fs_->SetFilesystemActive(true, IOStatus::OK()); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_LE(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  s = dbfull()->TEST_GetBGError();
  ASSERT_OK(s);

  Reopen(GetDefaultOptions());
  ASSERT_EQ("val", Get(Key(0)));
}

TEST_F(DBErrorHandlingFSTest, AtomicFlushReadError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(false);
  options.atomic_flush = true;
  CreateAndReopenWithCF({"pikachu"}, options);

  ASSERT_OK(Put(0, Key(0), "val"));
  ASSERT_OK(Put(1, Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeOutputValidation", [&](void*) {
        IOStatus st = IOStatus::IOError();
        st.SetRetryable(true);
        st.SetScope(IOStatus::IOErrorScope::kIOErrorScopeFile);
        fault_fs_->SetFilesystemActive(false, st);
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeDeleteFile",
      [&](void*) { fault_fs_->SetFilesystemActive(true, IOStatus::OK()); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush({0, 1});
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  ASSERT_EQ(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_RETRYABLE_IO_ERROR_COUNT));
  ASSERT_LE(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_COUNT));
  ASSERT_LE(0, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_AUTORESUME_RETRY_TOTAL_COUNT));
  s = dbfull()->TEST_GetBGError();
  ASSERT_OK(s);

  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        GetDefaultOptions()));
  ASSERT_EQ("val", Get(Key(0)));
}

TEST_F(DBErrorHandlingFSTest, AtomicFlushNoSpaceError) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.statistics = CreateDBStatistics();
  Status s;

  listener->EnableAutoRecovery(true);
  options.atomic_flush = true;
  CreateAndReopenWithCF({"pikachu"}, options);

  ASSERT_OK(Put(0, Key(0), "val"));
  ASSERT_OK(Put(1, Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack("BuildTable:create_file", [&](void*) {
    IOStatus st = IOStatus::NoSpace();
    fault_fs_->SetFilesystemActive(false, st);
  });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeDeleteFile",
      [&](void*) { fault_fs_->SetFilesystemActive(true, IOStatus::OK()); });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush({0, 1});
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kHardError);
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  ASSERT_EQ(listener->WaitForRecovery(5000000), true);
  ASSERT_LE(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_ERROR_COUNT));
  ASSERT_LE(1, options.statistics->getAndResetTickerCount(
                   ERROR_HANDLER_BG_IO_ERROR_COUNT));
  s = dbfull()->TEST_GetBGError();
  ASSERT_OK(s);

  ASSERT_OK(TryReopenWithColumnFamilies({kDefaultColumnFamilyName, "pikachu"},
                                        GetDefaultOptions()));
  ASSERT_EQ("val", Get(Key(0)));
}

TEST_F(DBErrorHandlingFSTest, CompactionReadRetryableErrorAutoRecover) {
  // In this test, in the first round of compaction, the FS is set to error.
  // So the first compaction fails due to retryable IO error and it is mapped
  // to soft error. Then, compaction is rescheduled, in the second round of
  // compaction, the FS is set to active and compaction is successful, so
  // the test will hit the CompactionJob::FinishCompactionOutputFile1 sync
  // point.
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  BlockBasedTableOptions table_options;
  table_options.no_block_cache = true;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Status s;
  std::atomic<bool> fail_first(false);
  std::atomic<bool> fail_second(true);
  Random rnd(301);
  DestroyAndReopen(options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(1024)));
  }
  s = Flush();
  ASSERT_OK(s);

  listener->OverrideBGError(Status(error_msg, Status::Severity::kHardError));
  listener->EnableAutoRecovery(false);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"},
       {"CompactionJob::FinishCompactionOutputFile1",
        "CompactionWriteRetryableErrorAutoRecover0"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::BackgroundCompaction:Start",
      [&](void*) { fault_fs_->SetFilesystemActive(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) { fail_first.store(true); });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "CompactionJob::Run():PausingManualCompaction:2", [&](void*) {
        if (fail_first.load() && fail_second.load()) {
          fault_fs_->SetFilesystemActive(false, error_msg);
          fail_second.store(false);
        }
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_OK(s);
  TEST_SYNC_POINT("CompactionWriteRetryableErrorAutoRecover0");
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  Reopen(GetDefaultOptions());
}

class DBErrorHandlingFencingTest : public DBErrorHandlingFSTest,
                                   public testing::WithParamInterface<bool> {};

TEST_P(DBErrorHandlingFencingTest, FlushWriteFenced) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = GetParam();
  Status s;

  listener->EnableAutoRecovery(true);
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "val"));
  SyncPoint::GetInstance()->SetCallBack("FlushJob::Start", [&](void*) {
    fault_fs_->SetFilesystemActive(false, IOStatus::IOFenced("IO fenced"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kFatalError);
  ASSERT_TRUE(s.IsIOFenced());
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_TRUE(s.IsIOFenced());
  Destroy(options);
}

TEST_P(DBErrorHandlingFencingTest, ManifestWriteFenced) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = GetParam();
  Status s;
  std::string old_manifest;
  std::string new_manifest;

  listener->EnableAutoRecovery(true);
  DestroyAndReopen(options);
  old_manifest = GetManifestNameFromLiveFiles();

  ASSERT_OK(Put(Key(0), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(Key(1), "val"));
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest", [&](void*) {
        fault_fs_->SetFilesystemActive(false, IOStatus::IOFenced("IO fenced"));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  s = Flush();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kFatalError);
  ASSERT_TRUE(s.IsIOFenced());
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_TRUE(s.IsIOFenced());
  Close();
}

TEST_P(DBErrorHandlingFencingTest, CompactionWriteFenced) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.level0_file_num_compaction_trigger = 2;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = GetParam();
  Status s;
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(0), "va;"));
  ASSERT_OK(Put(Key(2), "va;"));
  s = Flush();
  ASSERT_OK(s);

  listener->EnableAutoRecovery(true);
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->LoadDependency(
      {{"DBImpl::FlushMemTable:FlushMemTableFinished",
        "BackgroundCallCompaction:0"}});
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
      "BackgroundCallCompaction:0", [&](void*) {
        fault_fs_->SetFilesystemActive(false, IOStatus::IOFenced("IO fenced"));
      });
  ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(1), "val"));
  s = Flush();
  ASSERT_OK(s);

  s = dbfull()->TEST_WaitForCompact();
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kFatalError);
  ASSERT_TRUE(s.IsIOFenced());

  fault_fs_->SetFilesystemActive(true);
  s = dbfull()->Resume();
  ASSERT_TRUE(s.IsIOFenced());
  Destroy(options);
}

TEST_P(DBErrorHandlingFencingTest, WALWriteFenced) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.writable_file_max_buffer_size = 32768;
  options.listeners.emplace_back(listener);
  options.paranoid_checks = GetParam();
  Status s;
  Random rnd(301);

  listener->EnableAutoRecovery(true);
  DestroyAndReopen(options);

  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    ASSERT_OK(dbfull()->Write(wopts, &batch));
  };

  {
    WriteBatch batch;
    int write_error = 0;

    for (auto i = 100; i < 199; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    SyncPoint::GetInstance()->SetCallBack(
        "WritableFileWriter::Append:BeforePrepareWrite", [&](void*) {
          write_error++;
          if (write_error > 2) {
            fault_fs_->SetFilesystemActive(false,
                                           IOStatus::IOFenced("IO fenced"));
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    WriteOptions wopts;
    wopts.sync = true;
    s = dbfull()->Write(wopts, &batch);
    ASSERT_TRUE(s.IsIOFenced());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  fault_fs_->SetFilesystemActive(true);
  {
    WriteBatch batch;

    for (auto i = 0; i < 100; ++i) {
      ASSERT_OK(batch.Put(Key(i), rnd.RandomString(1024)));
    }

    WriteOptions wopts;
    wopts.sync = true;
    s = dbfull()->Write(wopts, &batch);
    ASSERT_TRUE(s.IsIOFenced());
  }
  Close();
}

// Drives RetryFlushesForErrorRecovery (the wait=true error-recovery path) with
// atomic_flush and two column families, so its flush_memtable_ids vector is
// built and paired with cfds in WaitForFlushMemTables. A soft, retryable
// WAL-disabled flush error sets the recovery reason to
// kErrorRecoveryRetryFlush, which is the reason Resume() routes through that
// function.
TEST_F(DBErrorHandlingFSTest, AtomicFlushErrorRecoveryTwoCFs) {
  std::shared_ptr<ErrorHandlerFSListener> listener =
      std::make_shared<ErrorHandlerFSListener>();
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.atomic_flush = true;
  options.listeners.emplace_back(listener);
  // Auto resume keeps the no-WAL error soft, so recovery retries the flushes
  options.max_bgerror_resume_count = 2;
  listener->EnableAutoRecovery(false);

  CreateAndReopenWithCF({"pikachu"}, options);

  IOStatus error_msg = IOStatus::IOError("Retryable IO Error");
  error_msg.SetRetryable(true);

  WriteOptions wo;
  wo.disableWAL = true;
  // Give the two CFs different per-CF memtable ids, so a wrong cfds/ids pairing
  // changes the values (not just their positions). CF0 seals one memtable via a
  // successful flush first, so its next immutable memtable is id 2 while CF1's
  // is id 1.
  ASSERT_OK(Put(0, Key(0), "v0", wo));
  ASSERT_OK(Flush(0));
  ASSERT_OK(Put(0, Key(1), "v0b", wo));
  ASSERT_OK(Put(1, Key(0), "v1", wo));

  HoldAutoRecovery();
  SyncPoint::GetInstance()->SetCallBack(
      "VersionSet::LogAndApply:WriteManifest",
      [&](void*) { fault_fs_->SetFilesystemActive(false, error_msg); });
  SyncPoint::GetInstance()->EnableProcessing();
  Status s = Flush({0, 1});
  ASSERT_EQ(s.severity(), ROCKSDB_NAMESPACE::Status::Severity::kSoftError);

  // Auto recovery routes through RetryFlushesForErrorRecovery(wait=true); the
  // pairing invariant in that function fires under a debug build if the ids
  // are misaligned with cfds.
  ASSERT_NO_FATAL_FAILURE(ActivateFSAndRecover());

  ASSERT_EQ("v0", Get(0, Key(0)));
  ASSERT_EQ("v0b", Get(0, Key(1)));
  ASSERT_EQ("v1", Get(1, Key(0)));
  Close();
}

// During SstFileManager-driven recovery from a hard NoSpace error, if a
// recovery flush hits a fatal I/O error and EventListener::OnBackgroundError()
// either downgrades it to a non-fatal kHardError or clears it to Status::OK(),
// recovery_error_ must remain non-OK with non-fatal severity so
// WaitForFlushMemTables() does not hang, SstFileManagerImpl retries, and
// automatic recovery succeeds.
void DBErrorHandlingFSTest::
    CheckFatalRecoveryErrorOverrideAllowsRetryAndRecovery(bool clear_to_ok) {
  if (mem_env_ != nullptr) {
    ROCKSDB_GTEST_SKIP("Test requires non-mock environment");
    return;
  }

  class OverrideFatalErrorListener : public EventListener {
   public:
    OverrideFatalErrorListener(FaultInjectionTestFS* fault_fs, bool clear_to_ok)
        : fault_fs_(fault_fs), clear_to_ok_(clear_to_ok) {}

    void OnBackgroundError(BackgroundErrorReason reason,
                           Status* bg_error) override {
      if (reason == BackgroundErrorReason::kFlush ||
          reason == BackgroundErrorReason::kFlushNoWAL) {
        fault_fs_->SetFilesystemActive(true);
        if (bg_error->severity() >= Status::Severity::kFatalError) {
          handled_fatal_error_.store(true);
          if (clear_to_ok_) {
            *bg_error = Status::OK();
          } else {
            *bg_error = Status(*bg_error, Status::Severity::kHardError);
          }
        }
      }
    }

    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      EXPECT_FALSE(bg_error.ok());
    }

    void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
      if (info.new_bg_error.ok()) {
        recovery_succeeded_.Set();
      }
    }

    bool HandledFatalError() const { return handled_fatal_error_.load(); }
    bool WaitForRecovery() { return recovery_succeeded_.Wait(); }

   private:
    FaultInjectionTestFS* fault_fs_;
    const bool clear_to_ok_;
    std::atomic<bool> handled_fatal_error_{false};
    TestEvent recovery_succeeded_;
  };

  std::shared_ptr<OverrideFatalErrorListener> listener =
      std::make_shared<OverrideFatalErrorListener>(fault_fs_.get(),
                                                   clear_to_ok);
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.listeners.emplace_back(listener);
  options.sst_file_manager.reset(NewSstFileManager(fault_env_.get()));
  DestroyAndReopen(options);

  ASSERT_OK(Put(Key(1), "val1"));

  std::atomic<int> flush_attempt{0};
  std::atomic<int> recovery_attempts{0};
  ThreadHold first_attempt;
  TestEvent second_attempt;
  Defer cleanup([this, &first_attempt]() {
    first_attempt.Release();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
  });

  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable", [&](void*) {
        const int attempt = flush_attempt.fetch_add(1);
        if (attempt == 0) {
          fault_fs_->SetFilesystemActive(false, IOStatus::NoSpace("No space"));
        } else if (attempt == 1) {
          fault_fs_->SetFilesystemActive(
              false, IOStatus::IOError("Fatal recovery flush error"));
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "SstFileManagerImpl::ErrorCleared", [&](void*) {
        const int attempt = recovery_attempts.fetch_add(1);
        if (attempt == 0) {
          first_attempt.Hold();
        } else if (attempt == 1) {
          second_attempt.Set();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  Status flush_s = Flush();
  ASSERT_EQ(Status::Code::kIOError, flush_s.code()) << flush_s.ToString();
  ASSERT_EQ(Status::SubCode::kNoSpace, flush_s.subcode()) << flush_s.ToString();

  // First SstFileManager recovery attempt hit the fatal flush error, which the
  // listener downgraded to kHardError or cleared to Status::OK().
  // WaitForFlushMemTables() must not hang, bg_error_ remains kHardError, and
  // recovery remains in progress for the retry.
  ASSERT_TRUE(first_attempt.WaitUntilHeld());
  ASSERT_TRUE(listener->HandledFatalError());
  ASSERT_EQ(2, flush_attempt.load());
  Status bg_err = dbfull()->TEST_GetBGError();
  ASSERT_EQ(Status::Code::kIOError, bg_err.code()) << bg_err.ToString();
  ASSERT_EQ(Status::SubCode::kNoSpace, bg_err.subcode()) << bg_err.ToString();
  ASSERT_EQ(Status::Severity::kHardError, bg_err.severity());
  const Status recovery_err = dbfull()->TEST_GetRecoveryError();
  EXPECT_EQ(Status::Code::kIOError, recovery_err.code())
      << recovery_err.ToString();
  if (clear_to_ok) {
    EXPECT_EQ(Status::Severity::kNoError, recovery_err.severity());
  } else {
    EXPECT_EQ(Status::Severity::kHardError, recovery_err.severity());
  }
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());

  // Release the first attempt so SstFileManagerImpl retries and recovers.
  first_attempt.Release();
  ASSERT_TRUE(listener->WaitForRecovery());
  ASSERT_TRUE(second_attempt.Wait());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);

  ASSERT_EQ(3, flush_attempt.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());

  // Verify writes and flushes succeed after automatic recovery.
  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->Close());
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

TEST_F(DBErrorHandlingFSTest,
       FatalRecoveryErrorLoweredByListenerAllowsRetryAndRecovery) {
  CheckFatalRecoveryErrorOverrideAllowsRetryAndRecovery(/*clear_to_ok=*/false);
}

TEST_F(DBErrorHandlingFSTest,
       FatalRecoveryErrorClearedByListenerAllowsRetryAndRecovery) {
  CheckFatalRecoveryErrorOverrideAllowsRetryAndRecovery(/*clear_to_ok=*/true);
}

// Verify that ErrorHandler::recovery_error_generation_ prevents a late
// EventListener::OnBackgroundError() callback from overwriting a newer
// recovery attempt's recovery_error_ after NotifyOnBackgroundError() releases
// and re-acquires db_mutex_.
TEST_F(DBErrorHandlingFSTest,
       RecoveryErrorGenerationPreventsStaleListenerOverwrite) {
  class StaleRecoveryListener : public EventListener {
   public:
    explicit StaleRecoveryListener(FaultInjectionTestFS* fault_fs)
        : fault_fs_(fault_fs) {}

    void SetDB(DBImpl* db) { db_ = db; }

    void OnBackgroundError(BackgroundErrorReason reason,
                           Status* bg_error) override {
      if ((reason == BackgroundErrorReason::kFlush ||
           reason == BackgroundErrorReason::kFlushNoWAL) &&
          bg_error->subcode() == Status::SubCode::kNoSpace &&
          !held_stale_error_.exchange(true)) {
        fault_fs_->SetFilesystemActive(true);
        // Wake WaitForFlushMemTables() so attempt 1 fails with the step-1
        // recovery_error_ and attempt 2 resets recovery_error_ while this
        // callback remains blocked.
        db_->TEST_SignalAllBgCv();
        stale_listener_hold_.Hold();
      }
    }

    void OnErrorRecoveryBegin(BackgroundErrorReason /*reason*/, Status bg_error,
                              bool* /*auto_recovery*/) override {
      EXPECT_FALSE(bg_error.ok());
    }

    void OnErrorRecoveryEnd(const BackgroundErrorRecoveryInfo& info) override {
      if (info.new_bg_error.ok()) {
        recovery_succeeded_.Set();
      }
    }

    bool WaitUntilStaleListenerHeld() {
      return stale_listener_hold_.WaitUntilHeld();
    }
    void ReleaseStaleListener() { stale_listener_hold_.Release(); }
    bool WaitForRecovery() { return recovery_succeeded_.Wait(); }

   private:
    FaultInjectionTestFS* fault_fs_;
    DBImpl* db_ = nullptr;
    std::atomic<bool> held_stale_error_{false};
    ThreadHold stale_listener_hold_;
    TestEvent recovery_succeeded_;
  };

  std::shared_ptr<StaleRecoveryListener> listener =
      std::make_shared<StaleRecoveryListener>(fault_fs_.get());
  Options options = GetDefaultOptions();
  options.env = fault_env_.get();
  options.create_if_missing = true;
  options.max_bgerror_resume_count = 2;
  options.bgerror_resume_retry_interval = 1;
  options.listeners.emplace_back(listener);
  DestroyAndReopen(options);
  listener->SetDB(dbfull());

  ASSERT_OK(Put(Key(1), "val1"));

  std::atomic<int> flush_attempt{0};
  std::atomic<int> resume_attempt{0};
  ThreadHold before_start;
  TestEvent attempt2_before_wait;
  TestEvent attempt2_flush_checked;
  Defer cleanup([this, &before_start, &listener]() {
    before_start.Release();
    listener->ReleaseStaleListener();
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    fault_fs_->SetFilesystemActive(true);
  });

  SyncPoint::GetInstance()->SetCallBack(
      "RecoverFromRetryableBGIOError:BeforeStart",
      [&](void*) { before_start.Hold(); });
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::ResumeImpl:BeforeWaitForBackgroundWork", [&](void*) {
        if (resume_attempt.fetch_add(1) == 1) {
          attempt2_before_wait.Set();
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "BuildTable:BeforeFinishBuildTable", [&](void*) {
        const int attempt = flush_attempt.fetch_add(1);
        if (attempt == 0) {
          IOStatus stale_err = IOStatus::NoSpace("Stale recovery flush error");
          stale_err.SetRetryable(true);
          fault_fs_->SetFilesystemActive(false, stale_err);
        } else if (attempt == 1) {
          EXPECT_OK(dbfull()->TEST_GetRecoveryError());
          attempt2_flush_checked.Set();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  IOStatus initial_err = IOStatus::IOError("Initial retryable flush error");
  initial_err.SetRetryable(true);
  dbfull()->TEST_SetBGError(initial_err, BackgroundErrorReason::kFlush);

  ASSERT_TRUE(before_start.WaitUntilHeld());
  before_start.Release();

  // Attempt 1's HandleKnownErrors() recorded recovery_error_ in step 1 and is
  // now held inside OnBackgroundError(). Meanwhile, attempt 1 failed and
  // attempt 2 reset recovery_error_ to OK (advancing
  // recovery_error_generation_) before blocking in WaitForBackgroundWork().
  ASSERT_TRUE(listener->WaitUntilStaleListenerHeld());
  ASSERT_TRUE(attempt2_before_wait.Wait());
  ASSERT_TRUE(dbfull()->TEST_IsRecoveryInProgress());
  ASSERT_OK(dbfull()->TEST_GetRecoveryError());

  // Release the stale listener. Its generation no longer matches attempt 2's,
  // so it must not overwrite attempt 2's recovery_error_, allowing attempt 2
  // to complete and recover cleanly.
  listener->ReleaseStaleListener();
  ASSERT_TRUE(attempt2_flush_checked.Wait());
  ASSERT_TRUE(listener->WaitForRecovery());

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  fault_fs_->SetFilesystemActive(true);

  ASSERT_EQ(2, flush_attempt.load());
  ASSERT_OK(dbfull()->TEST_GetBGError());
  ASSERT_OK(dbfull()->TEST_GetRecoveryError());
  ASSERT_FALSE(dbfull()->TEST_IsRecoveryInProgress());

  ASSERT_OK(Put(Key(2), "val2"));
  ASSERT_OK(Flush());

  ASSERT_OK(db_->Close());
  Close();
  ASSERT_OK(TryReopen(options));
  ASSERT_EQ("val1", Get(Key(1)));
  ASSERT_EQ("val2", Get(Key(2)));
  Destroy(options);
}

INSTANTIATE_TEST_CASE_P(DBErrorHandlingFSTest, DBErrorHandlingFencingTest,
                        ::testing::Bool());

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
