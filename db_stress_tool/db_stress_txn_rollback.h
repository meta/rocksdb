//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// The rollback after a failed commit of a prepared transaction, as db_stress
// runs it. It is header-only so that TransactionTest, with its fault-injection
// file system, can test it without linking db_stress.

#pragma once

#include <functional>
#include <string>

#include "rocksdb/db.h"
#include "rocksdb/status.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/utilities/transaction.h"

namespace ROCKSDB_NAMESPACE {

struct PreparedTxnRollbackResult {
  // The status of the last Rollback() call.
  Status status;
  // Rollback() calls after a successful DB::Resume(), plus DB::Resume() calls
  // that failed with a retryable error.
  int recovery_retries = 0;
  // DB::Resume() calls that returned Busy because another recovery was
  // running.
  int resume_busy_count = 0;
  std::string last_resume_status;
};

// Rolls back `txn`, a prepared transaction whose commit failed. While the
// rollback fails with an error that `is_retryable` accepts, and `db` is not
// null, calls `db->Resume()` and retries the rollback after a successful
// Resume(). A Busy Resume() waits for the recovery that another thread runs.
//
// A Resume() that fails with an error that `is_retryable` accepts, below
// fatal severity, is retried as well: its recovery can fail on a transient
// error, such as a fault in its recovery flush, and no automatic recovery is
// pending after a failed manual Resume(). The severity is that of the status
// Resume() returns, not of the stored background error. An error from
// Resume()'s own recovery, such as a failed recovery flush, usually carries no
// severity. When that error makes the stored background error fatal, the loop
// retries once more; that Resume() returns the stored fatal error, and the
// loop ends. Any other Resume() failure ends the loop at once.
inline PreparedTxnRollbackResult RollbackPreparedTxnWithRecovery(
    DB* db, Transaction& txn, SystemClock& clock,
    const std::function<bool(const Status&)>& is_retryable) {
  // Retry budget: count rollback attempts (after Resume succeeds) and Resume()
  // calls failed by a retryable error, not time spent waiting for recovery to
  // finish on another thread. With many concurrent threads hitting write
  // errors, recovery can take much longer than individual threads' retry
  // budgets.
  constexpr int kMaxRecoveryRetries = 100;
  constexpr int kMaxResumeBusyWaits = 3000;
  constexpr int kRetryIntervalMicros = 10 * 1000;
  PreparedTxnRollbackResult result;
  result.status = txn.Rollback();
  if (result.status.ok() || !is_retryable(result.status) || db == nullptr) {
    return result;
  }
  while (result.recovery_retries < kMaxRecoveryRetries &&
         result.resume_busy_count < kMaxResumeBusyWaits) {
    const Status resume_s = db->Resume();
    result.last_resume_status = resume_s.ToString();
    if (resume_s.ok()) {
      ++result.recovery_retries;
      result.status = txn.Rollback();
      if (result.status.ok() || !is_retryable(result.status)) {
        break;
      }
    } else if (resume_s.IsBusy()) {
      ++result.resume_busy_count;
    } else if (is_retryable(resume_s) &&
               resume_s.severity() < Status::Severity::kFatalError) {
      ++result.recovery_retries;
    } else {
      break;
    }
    clock.SleepForMicroseconds(kRetryIntervalMicros);
  }
  return result;
}

}  // namespace ROCKSDB_NAMESPACE
