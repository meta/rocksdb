//  Copyright (c) 2018-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#pragma once

#include <sstream>

#include "monitoring/instrumented_mutex.h"
#include "options/db_options.h"
#include "rocksdb/io_status.h"
#include "rocksdb/listener.h"
#include "rocksdb/status.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class DBImpl;

// This structure is used to store the DB recovery context. The context is
// the information that related to the recover actions. For example, it contains
// FlushReason, which tells the flush job why this flush is called.
struct DBRecoverContext {
  FlushReason flush_reason;
  bool flush_after_recovery;
  // A non-zero value is an inclusive upper bound on WAL file handles that
  // recovery must not reuse. Recovery must not declare success until every
  // column family has atomically advanced beyond it in the MANIFEST.
  uint64_t failed_wal_number;
  // Highest sequence assigned to the write group whose WAL outcome is
  // indeterminate. Reserving it prevents a later acknowledged write from
  // reusing a sequence that might exist in the abandoned WAL.
  uint64_t failed_wal_sequence;
  // First sequence in the same indeterminate write group. Generic errors keep
  // this evidence without reserving it, in case a retry later establishes that
  // the WAL handle is file-scoped and activates the stronger recovery path.
  uint64_t failed_wal_sequence_start;

  DBRecoverContext()
      : flush_reason(FlushReason::kErrorRecovery),
        flush_after_recovery(false),
        failed_wal_number(0),
        failed_wal_sequence(0),
        failed_wal_sequence_start(0) {}
  explicit DBRecoverContext(FlushReason reason)
      : flush_reason(reason),
        flush_after_recovery(false),
        failed_wal_number(0),
        failed_wal_sequence(0),
        failed_wal_sequence_start(0) {}

  bool IsWALWriteErrorRecovery() const { return failed_wal_number != 0; }
};

class ErrorHandler {
 public:
  ErrorHandler(DBImpl* db, const ImmutableDBOptions& db_options,
               InstrumentedMutex* db_mutex)
      : db_(db),
        db_options_(db_options),
        cv_(db_mutex),
        end_recovery_(false),
        recovery_thread_(nullptr),
        db_mutex_(db_mutex),
        auto_recovery_(false),
        recovery_in_prog_(false),
        soft_error_no_bg_work_(false),
        allow_db_shutdown_(true),
        is_db_stopped_(false),
        bg_error_stats_(db_options.statistics) {
    // Clear the checked flag for uninitialized errors
    bg_error_.PermitUncheckedError();
    recovery_error_.PermitUncheckedError();
  }

  void EnableAutoRecovery() { auto_recovery_ = true; }

  Status::Severity GetErrorSeverity(BackgroundErrorReason reason,
                                    Status::Code code, Status::SubCode subcode);

  void SetBGError(const Status& bg_err, BackgroundErrorReason reason,
                  bool wal_related = false);
  void SetBGError(const Status& bg_err, BackgroundErrorReason reason,
                  bool wal_related, DBRecoverContext context);

  void SetBGErrorNoAutoRecovery(const Status& bg_err,
                                BackgroundErrorReason reason);

  Status GetBGError() const { return bg_error_; }

  Status GetRecoveryError() const { return recovery_error_; }

  // Records `error` as the error of the running recovery without changing the
  // background error. A recovery flush calls it when it gives up without
  // reporting a background error, so that the recovery, which waits for that
  // flush until it finishes or the recovery has an error, stops waiting and
  // fails. Does nothing if no recovery runs or the recovery already has an
  // error.
  // REQUIRES: db mutex held
  void SetRecoveryError(const IOStatus& error);

  // REQUIREs: db mutex held
  //
  // Returns non-OK status if encountered error during recovery.
  // Returns OK if bg error is successfully cleared. May releases and
  // re-acquire db mutex to notify listeners. However, DB close (if initiated)
  // will be blocked until db mutex is released after return.
  Status ClearBGError();

  bool IsDBStopped() { return is_db_stopped_.load(std::memory_order_acquire); }

  // Whether SetBGError() handles `io_error` as a retryable IO error, which
  // gives a background error that a recovery can clear: an error with data
  // loss outside one file is unrecoverable, a NoSpace error goes to the
  // SstFileManager, and otherwise a file-scope or retryable error is
  // retryable.
  static bool IsRetryableIOError(const IOStatus& io_error) {
    const bool file_scope =
        io_error.GetScope() == IOStatus::IOErrorScope::kIOErrorScopeFile;
    if (io_error.ok() || (!file_scope && io_error.GetDataLoss())) {
      return false;
    }
    return io_error.subcode() != IOStatus::SubCode::kNoSpace &&
           (file_scope || io_error.GetRetryable());
  }

  // Whether `io_error` is an IOError that SetBGError() with reason
  // kManifestWrite makes a hard error, which a recovery can clear: one that
  // IsRetryableIOError() accepts, or a NoSpace error (see ErrorSeverityMap)
  // that has file scope or is not marked as data loss. A status with another
  // code is never accepted, although SetBGError() also treats it as
  // retryable if it has the retryable flag or file scope. DB::Open() uses this
  // as its policy for which MANIFEST write errors let the open go on.
  static bool IsRecoverableManifestWriteError(const IOStatus& io_error) {
    if (!io_error.IsIOError()) {
      return false;
    }
    if (IsRetryableIOError(io_error)) {
      return true;
    }
    return io_error.subcode() == IOStatus::SubCode::kNoSpace &&
           (io_error.GetScope() == IOStatus::IOErrorScope::kIOErrorScopeFile ||
            !io_error.GetDataLoss());
  }

  bool IsBGWorkStopped() {
    assert(db_mutex_);
    db_mutex_->AssertHeld();
    return !bg_error_.ok() &&
           (bg_error_.severity() >= Status::Severity::kHardError ||
            !auto_recovery_ || soft_error_no_bg_work_);
  }

  bool IsSoftErrorNoBGWork() { return soft_error_no_bg_work_; }

  bool IsRecoveryInProgress() { return recovery_in_prog_; }

  // Whether a WAL writer that saw an I/O error may have its error reset, so
  // that its buffer write, sync or close is tried again. True only while a
  // recovery that can still succeed is in progress (background error below
  // kFatalError). A fatal error is never cleared, so a retry can't help a
  // recovery succeed.
  // REQUIRES: db mutex held
  bool CanRetryFailedWALWrites() const {
    db_mutex_->AssertHeld();
    return recovery_in_prog_ &&
           bg_error_.severity() < Status::Severity::kFatalError;
  }

  // With manual_wal_flush, a failed WAL buffer write drops the buffer, which
  // may hold acknowledged writes, and a failed WAL sync leaves the WAL file in
  // an unknown state. DBImpl marks such a failure when it records it as a
  // background error, with the DB mutex held, next to SetBGError().
  // SwitchMemtable() records every failed buffer write, so it marks every
  // one. WALIOStatusCheck() records a failure only when
  // DBImpl::WALErrorBecomesBGError() is true. A failure that it does not
  // record (paranoid_checks off, or a Busy or Incomplete status) only resets
  // the WAL writer, and the WAL stays in use, so it is not marked.
  // WALIOStatusCheck() also marks only a failure that may have lost records
  // of the current WAL (see DBImpl::CurrentWALState). A failed sync or close
  // of a closed WAL, and a failed WAL directory fsync, are not marked: a
  // closed WAL had its buffer written when it was closed, the directory fsync
  // runs after the WAL files were written and synced, and FlushWAL() writes
  // only the current WAL.
  // FlushWAL() also marks a failed buffer write right away, before it records
  // the error, so that a concurrent FlushWAL() sees the mark in that window.
  // The mark stays until ClearBGError() clears the background error.
  void MarkManualWALWriteFailed() {
    manual_wal_write_failed_.store(true, std::memory_order_release);
  }

  bool ManualWALWriteFailed() const {
    return manual_wal_write_failed_.load(std::memory_order_acquire);
  }

  // Returns the background error when FlushWAL() with manual_wal_flush must
  // not write the WAL buffer, and OK otherwise. FlushWAL() must not write it
  // while the DB is stopped (kHardError or worse) after a buffer write or
  // sync of the current WAL failed (ManualWALWriteFailed()). A recovery
  // memtable switch may have reset the failed WAL writer and moved to a new
  // WAL, so an OK from the new WAL would hide lost writes. With a healthy
  // current WAL, FlushWAL() writes the buffer, and syncs it when asked, even
  // while the DB is stopped, so the synced records survive a crash.
  // REQUIRES: db mutex held
  Status GetErrorBlockingManualWALFlush() const {
    db_mutex_->AssertHeld();
    if (is_db_stopped_.load(std::memory_order_acquire) &&
        ManualWALWriteFailed()) {
      return bg_error_;
    }
    return Status::OK();
  }

  // REQUIRES: db mutex held
  bool ReadyForShutdown() {
    db_mutex_->AssertHeld();
    return !recovery_in_prog_ && allow_db_shutdown_;
  }

  Status RecoverFromBGError(bool is_manual = false);
  void CancelErrorRecoveryForShutDown();

  void EndAutoRecovery();

  void AddFilesToQuarantine(
      const autovector<const autovector<uint64_t>*>& files_to_quarantine);

  const autovector<uint64_t>& GetFilesToQuarantine() const {
    db_mutex_->AssertHeld();
    return files_to_quarantine_;
  }

  void ClearFilesToQuarantine();

 private:
  void RecordStats(
      const std::vector<Tickers>& ticker_types,
      const std::vector<std::tuple<Histograms, uint64_t>>& int_histograms);

  DBImpl* db_;
  const ImmutableDBOptions& db_options_;
  Status bg_error_;
  // Records the first error observed during the current recovery attempt.
  // Read by ClearBGError(), WaitForFlushMemTables(),
  // AtomicFlushMemTablesToOutputFiles(), and RecoverFromRetryableBGIOError().
  // Invariant once HandleKnownErrors() finishes listener notification:
  // recovery_error_.severity() <= bg_error_.severity().
  IOStatus recovery_error_;
  // Monotonically incremented under db_mutex_ on every write or reset of
  // recovery_error_, so HandleKnownErrors() does not overwrite a newer
  // recovery attempt's recovery_error_ after NotifyOnBackgroundError()
  // releases and re-acquires db_mutex_.
  uint64_t recovery_error_generation_ = 0;
  // The condition variable used with db_mutex during auto resume for time
  // wait.
  InstrumentedCondVar cv_;
  bool end_recovery_;
  std::unique_ptr<port::Thread> recovery_thread_;

  InstrumentedMutex* db_mutex_;
  // A flag indicating whether automatic recovery from errors is enabled. Auto
  // recovery applies for delegating to SstFileManager to handle no space type
  // of errors. This flag doesn't control the auto resume behavior to recover
  // from retryable IO errors.
  bool auto_recovery_;
  bool recovery_in_prog_;
  // A flag to indicate that for the soft error, we should not allow any
  // background work except the work is from recovery.
  bool soft_error_no_bg_work_;
  // Used in ClearBGError() to prevent DB from being closed.
  bool allow_db_shutdown_;

  // Used to store the context for recover, such as flush reason.
  DBRecoverContext recover_context_;
  std::atomic<bool> is_db_stopped_;
  // See MarkManualWALWriteFailed().
  std::atomic<bool> manual_wal_write_failed_{false};

  // The pointer of DB statistics.
  std::shared_ptr<Statistics> bg_error_stats_;

  // During recovery from manifest IO errors, files whose VersionEdits entries
  // could be in an ambiguous state are quarantined and file deletion refrain
  // from deleting them. Successful recovery will clear this vector. Files are
  // added to this vector while DB mutex was locked, this data structure is
  // unsorted.
  autovector<uint64_t> files_to_quarantine_;

  void SetBGErrorImpl(const Status& bg_err, BackgroundErrorReason reason,
                      bool wal_related, DBRecoverContext context,
                      bool allow_auto_recovery);
  void HandleKnownErrors(const Status& bg_err, BackgroundErrorReason reason,
                         const DBRecoverContext& context,
                         bool allow_auto_recovery);
  // REQUIRES: db_mutex_ held. When replacing the general recovery context,
  // retain WAL facts accumulated from concurrent errors independently.
  void UpdateRecoveryContext(const DBRecoverContext& context,
                             bool replace_existing_context);
  Status OverrideNoSpaceError(const Status& bg_error, bool* auto_recovery);
  void RecoverFromNoSpace();

  // REQUIRES: db_mutex_ held. May release and re-acquire it. Called before a
  // soft error is cleared without DBImpl::ResumeImpl(). Writes a new MANIFEST
  // and purges obsolete files when the quarantine is not empty or
  // VersionSet::io_status() is not OK. See the comment at the definition.
  Status WriteNewManifestBeforeDirectClear();
  void StartRecoverFromRetryableBGIOError(const IOStatus& io_error);
  void RecoverFromRetryableBGIOError();
  // If recovery is in progress, record the first new error for the current
  // attempt. A more severe error replaces the current background error.
  void CheckAndSetRecoveryAndBGError(const Status& bg_err,
                                     const DBRecoverContext& context);
};

}  // namespace ROCKSDB_NAMESPACE
