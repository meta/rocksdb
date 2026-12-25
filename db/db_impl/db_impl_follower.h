//  Copyright (c) 2024-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <string>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/db_impl/db_impl_secondary.h"
#include "logging/logging.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {

class DBImplFollower : public DBImplSecondary {
 public:
  DBImplFollower(const DBOptions& db_options, std::unique_ptr<Env>&& env,
                 const std::string& dbname, std::string src_path);
  ~DBImplFollower() override;

  Status Close() override;

  // Opens a follower, or a tail reader when `tail_reader` is true (see
  // DB::OpenAsFollower() and DB::OpenAsTailReader()).
  static Status OpenImpl(
      const DBOptions& db_options, const std::string& dbname,
      const std::string& src_path,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr,
      bool tail_reader);

 protected:
  bool OwnTablesAndLogs() const override {
    // TODO: Change this to true once we've properly implemented file
    // deletion for the read scaling case
    return true;
  }

  // One catch-up step of the periodic refresh thread. A tail reader replaces
  // it with its staged catch-up.
  virtual Status CatchUp() { return TryCatchUpWithLeader(); }

  // The gate of the open-time recovery, or nullptr. A tail reader gates the
  // recovery so that it ends at the writer's newest fence token.
  virtual ManifestUnitGate* RecoveryUnitGate() { return nullptr; }

  // Stops and joins the periodic refresh thread. Close() calls it, and a
  // subclass destructor must call it first, so that no catch-up runs on a
  // partly destroyed object.
  void StopCatchUpThread();

  // Wakes the periodic refresh thread now, instead of at the next period.
  void WakeCatchUp() {
    MutexLock l(&mu_);
    wake_requested_ = true;
    cv_.SignalAll();
  }

  // Moves the pending output marker to the current next file number, as
  // every catch-up does, so that a purge keeps the files it just added.
  // REQUIRES: mutex_ held.
  void RefreshPendingOutputs() {
    ReleaseFileNumberFromPendingOutputs(pending_outputs_inserted_elem_);
    pending_outputs_inserted_elem_.reset(new std::list<uint64_t>::iterator(
        CaptureCurrentFileNumberInPendingOutputs()));
  }

  Status Recover(const std::vector<ColumnFamilyDescriptor>& column_families,
                 bool /*readonly*/, bool /*error_if_wal_file_exists*/,
                 bool /*error_if_data_exists_in_wals*/,
                 bool /*is_retry*/ = false, uint64_t* = nullptr,
                 RecoveryContext* /*recovery_ctx*/ = nullptr,
                 bool* /*can_retry*/ = nullptr) override;

 private:
  friend class DB;

  Status TryCatchUpWithLeader();
  void PeriodicRefresh();

  // Waits up to `wait_ms` on cv_, unless a wake is already requested, and
  // clears the request.
  void WaitForCatchUp(uint64_t wait_ms);

  std::unique_ptr<Env> env_guard_;
  std::unique_ptr<port::Thread> catch_up_thread_;
  std::atomic<bool> stop_requested_;
  std::string src_path_;
  port::Mutex mu_;
  port::CondVar cv_;
  // Set by WakeCatchUp(), so that a wake during a pass is not lost. Protected
  // by mu_.
  bool wake_requested_ = false;
  std::unique_ptr<std::list<uint64_t>::iterator> pending_outputs_inserted_elem_;
};
}  // namespace ROCKSDB_NAMESPACE
