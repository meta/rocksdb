//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#pragma once

#include <cassert>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "db/error_handler.h"
#include "db/event_helpers.h"
#include "file/sst_file_manager_impl.h"
#include "logging/event_logger.h"
#include "monitoring/instrumented_mutex.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/listener.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/sst_file_manager.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "test_util/sync_point.h"
#include "util/cast_util.h"

namespace ROCKSDB_NAMESPACE {

class BlobFileCompletionCallback {
 public:
  BlobFileCompletionCallback(
      SstFileManager* sst_file_manager, InstrumentedMutex* mutex,
      ErrorHandler* error_handler, EventLogger* event_logger,
      const std::vector<std::shared_ptr<EventListener>>& listeners,
      const std::string& dbname)
      : event_logger_(event_logger), listeners_(listeners), dbname_(dbname) {
    sst_file_manager_ = sst_file_manager;
    mutex_ = mutex;
    error_handler_ = error_handler;
  }

  void OnBlobFileCreationStarted(const std::string& file_name,
                                 const std::string& column_family_name,
                                 int job_id,
                                 BlobFileCreationReason creation_reason) {
    // Notify the listeners.
    EventHelpers::NotifyBlobFileCreationStarted(listeners_, dbname_,
                                                column_family_name, file_name,
                                                job_id, creation_reason);
  }

  Status OnBlobFileCompleted(
      const std::string& file_name, const std::string& column_family_name,
      int job_id, uint64_t file_number, BlobFileCreationReason creation_reason,
      const Status& report_status, const std::string& checksum_value,
      const std::string& checksum_method, uint64_t blob_count,
      uint64_t blob_bytes, bool set_bg_error_on_space_limit) {
    Status s;

    auto sfm = static_cast<SstFileManagerImpl*>(sst_file_manager_);
    if (sfm) {
      // Report new blob files to SstFileManagerImpl
      s = sfm->OnAddFile(file_name);
      if (sfm->IsMaxAllowedSpaceReached()) {
        s = Status::SpaceLimit("Max allowed space was reached");
        TEST_SYNC_POINT(
            "BlobFileCompletionCallback::CallBack::MaxAllowedSpaceReached");
        if (set_bg_error_on_space_limit) {
          // This callback historically reports space limits as flush errors.
          SetBGError(s);
        }
      }
    }

    NotifyCreationFinished(
        file_name, column_family_name, job_id, file_number, creation_reason,
        (!report_status.ok() ? report_status : s), checksum_value,
        checksum_method, blob_count, blob_bytes);
    return s;
  }

  // For a complete blob file that is kept even when the space limit is
  // reached. The file is registered with the SstFileManager at `file_size`,
  // which cannot fail, and its creation is reported as successful. Returns
  // whether the max allowed space is reached; the caller sets the background
  // error, because this does not acquire the DB mutex.
  bool OnKeptBlobFileCompleted(
      const std::string& file_name, const std::string& column_family_name,
      int job_id, uint64_t file_number, BlobFileCreationReason creation_reason,
      const std::string& checksum_value, const std::string& checksum_method,
      uint64_t blob_count, uint64_t blob_bytes, uint64_t file_size) {
    bool space_limit_reached = false;

    SstFileManagerImpl* sfm =
        static_cast_with_check<SstFileManagerImpl>(sst_file_manager_);
    if (sfm) {
      sfm->OnAddFile(file_name, file_size).PermitUncheckedError();
      space_limit_reached = sfm->IsMaxAllowedSpaceReached();
      if (space_limit_reached) {
        TEST_SYNC_POINT(
            "BlobFileCompletionCallback::CallBack::MaxAllowedSpaceReached");
      }
    }

    NotifyCreationFinished(file_name, column_family_name, job_id, file_number,
                           creation_reason, Status::OK(), checksum_value,
                           checksum_method, blob_count, blob_bytes);
    return space_limit_reached;
  }

  // Indirect blob GC calls this for an output file whose creation started
  // (OnBlobFileCreationStarted()) but that does not get its final blob file
  // name: the job failed before or during the rename, or the output would not
  // reclaim bytes. It reports the failed creation to the listeners, so the
  // start event has a matching finish event. It does not register the file with
  // the SstFileManager, because the job deletes the file. `status` must not be
  // OK.
  void OnBlobFileAbandoned(const std::string& file_name,
                           const std::string& column_family_name, int job_id,
                           uint64_t file_number,
                           BlobFileCreationReason creation_reason,
                           const Status& status) {
    assert(!status.ok());
    NotifyCreationFinished(file_name, column_family_name, job_id, file_number,
                           creation_reason, status, /*checksum_value=*/"",
                           /*checksum_method=*/"", /*blob_count=*/0,
                           /*blob_bytes=*/0);
  }

  void SetBGError(const Status& s) {
    InstrumentedMutexLock l(mutex_);
    error_handler_->SetBGError(s, BackgroundErrorReason::kFlush);
  }

 private:
  void NotifyCreationFinished(const std::string& file_name,
                              const std::string& column_family_name, int job_id,
                              uint64_t file_number,
                              BlobFileCreationReason creation_reason,
                              const Status& status,
                              const std::string& checksum_value,
                              const std::string& checksum_method,
                              uint64_t blob_count, uint64_t blob_bytes) {
    EventHelpers::LogAndNotifyBlobFileCreationFinished(
        event_logger_, listeners_, dbname_, column_family_name, file_name,
        job_id, file_number, creation_reason, status,
        (checksum_value.empty() ? kUnknownFileChecksum : checksum_value),
        (checksum_method.empty() ? kUnknownFileChecksumFuncName
                                 : checksum_method),
        blob_count, blob_bytes);
  }

  SstFileManager* sst_file_manager_;
  InstrumentedMutex* mutex_;
  ErrorHandler* error_handler_;
  EventLogger* event_logger_;
  std::vector<std::shared_ptr<EventListener>> listeners_;
  std::string dbname_;
};
}  // namespace ROCKSDB_NAMESPACE
