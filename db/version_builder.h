//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
#pragma once

#include <memory>

#include "db/version_edit.h"
#include "rocksdb/file_system.h"
#include "rocksdb/metadata.h"
#include "rocksdb/slice_transform.h"

namespace ROCKSDB_NAMESPACE {

struct ImmutableCFOptions;
class TableCache;
class VersionStorageInfo;
class VersionEdit;
struct FileMetaData;
class InternalStats;
class Version;
class VersionSet;
class VersionEditHandler;
class ColumnFamilyData;
class CacheReservationManager;

// A helper class so we can efficiently apply a whole sequence
// of edits to a particular state without creating intermediate
// Versions that contain full copies of the intermediate state.
class VersionBuilder {
 public:
  VersionBuilder(const FileOptions& file_options,
                 const ImmutableCFOptions* ioptions, TableCache* table_cache,
                 VersionStorageInfo* base_vstorage, VersionSet* version_set,
                 std::shared_ptr<CacheReservationManager>
                     file_metadata_cache_res_mgr = nullptr,
                 ColumnFamilyData* cfd = nullptr,
                 VersionEditHandler* version_edit_handler = nullptr,
                 bool track_found_and_missing_files = false,
                 bool allow_incomplete_valid_version = false);
  ~VersionBuilder();

  bool CheckConsistencyForNumLevels();

  // Applies `edit` to the builder. The caller must make sure that no other
  // thread uses the builder and that its base Version stays alive. Callers
  // usually do this by holding the DB mutex. Offline tools that own the
  // VersionSet alone (for example OfflineManifestWriter) hold no DB mutex. In
  // the unlocked apply of LogAndApplyWithUnlockedApply(),
  // VersionSet::LogAndApplyHelper() owns the builder, holds a reference to its
  // base Version and is the head of the MANIFEST writer queue, so no other
  // thread changes the builder or installs a Version.
  Status Apply(const VersionEdit* edit);

  // Save the current Version to the provided `vstorage`.
  Status SaveTo(VersionStorageInfo* vstorage);

  // Saving a Version can also be done in two steps, so that step 2 (the blob
  // files and the consistency check) can run with the DB mutex released (see
  // VersionSet::ProcessManifestWrites()). Step 1 saves the SST metadata and
  // the compact cursors. The caller must hold the DB mutex, because this step
  // increments FileMetaData reference counts, which are not atomic.
  Status SaveTableFilesTo(VersionStorageInfo* vstorage) const;

  // Step 2, after SaveTableFilesTo(), does two things: it saves the blob file
  // metadata and the list of dropped blob files (see
  // VersionStorageInfo::GetDroppedBlobFiles()), and then it checks the
  // consistency of the whole new Version, SST files and blob files. When
  // force_consistency_checks is on (the default) or in debug builds, the check
  // walks every SST. We expect, without a measurement, that this check is the
  // main cost of this step. This step is different from
  // VersionStorageInfo::PrepareForVersionAppend(), which builds derived data
  // such as file indexes. VersionSet::AppendVersion() marks the
  // VersionStorageInfo as finalized later.
  //
  // Step 2 does not need the DB mutex, because no other thread changes the
  // state it reads. The builder and the new Version are not shared yet. The
  // parts of the base Version that this step reads (its blob file list, its
  // dropped blob file list and its relocation state, and the file numbers,
  // keys, sequence numbers, epoch numbers and oldest blob file numbers of its
  // SSTs) do not change while the base Version is referenced. So the caller
  // must keep the base Version of the builder referenced until this returns.
  //
  // The step copies shared_ptr<BlobFileMetaData> (the reference count is
  // atomic) and creates new BlobFileMetaData objects for the blob files that
  // the edits add or change. It does not touch FileMetaData reference
  // counts.
  Status SaveBlobFilesAndCheckTo(VersionStorageInfo* vstorage);

  // Load table handlers for newly added files in the builder. This does not
  // load any files in the base storage.
  Status LoadTableHandlers(InternalStats* internal_stats, int max_threads,
                           bool prefetch_index_and_filter_in_cache,
                           bool is_initial_load,
                           const MutableCFOptions& mutable_cf_options,
                           size_t max_file_size_for_l0_meta_pin,
                           const ReadOptions& read_options);

  //============APIs only used by VersionEditHandlerPointInTime ============//

  // The builder can find all the files to build a `Version`. Or if
  // `allow_incomplete_valid_version_` is true and the version history is never
  // edited in an atomic group, and only a suffix of L0 SST files and their
  // associated blob files are missing.
  // From the users' perspective, missing a suffix of L0 files means missing the
  // user's most recently written data. So the remaining available files still
  // presents a valid point in time view, although for some previous time.
  // This validity check result will be cached and reused if the Version is not
  // updated between two validity checks.
  bool ValidVersionAvailable();

  bool HasMissingFiles() const;

  // Make blob files that are missing on disk never invalidate a Version.
  // Instead, each such blob file is left out of the saved Version and recorded
  // in it as a dropped blob file (see
  // VersionStorageInfo::GetDroppedBlobFiles()), unless no SST file can
  // reference it. Missing SST files are handled the same way with or without
  // this, and a blob file left out because it is only linked to missing L0 SST
  // files is recorded as dropped too.
  // REQUIRES: track_found_and_missing_files and allow_incomplete_valid_version
  // are true, and no edit has been applied yet.
  void RecordMissingBlobFilesAsDropped();

  // Returns true after RecordMissingBlobFilesAsDropped() was called.
  // VersionEditHandlerPointInTime::CheckRepairFallbackAgainstGc() uses it to
  // skip the builders that do not record dropped blob files.
  bool RecordsMissingBlobFilesAsDropped() const;

  // Moves out the staged relocation file and route changes, which can be large
  // after a long replay, so that they can be freed without the DB mutex while
  // the builder itself is destroyed under it (see
  // VersionSet::FreeBlobRelocationState()). Returns null when there is nothing
  // to move. The builder must not be used afterwards.
  std::shared_ptr<void> ReleaseBlobRelocationChanges();

  // True if a relocation file that the current replay state still uses is
  // missing on disk or fails verification. A file that an old edit added and a
  // later edit deleted does not count. Requires tracking of found and missing
  // files.
  bool HasMissingBlobRelocationFiles() const;

  // True if an edit applied to this builder removed blob file `file_number` on
  // purpose: a blob file retirement (indirect blob GC moved its values) or a
  // relocation file deletion.
  bool IsBlobFileRemovedByGc(uint64_t file_number) const;

  // When applying a sequence of VersionEdits, intermediate files are the ones
  // that are added and then deleted. Returns the tracked files and clears them
  // so that subsequent VersionEdits start with a clean state.
  std::vector<std::string> GetAndClearIntermediateFiles();

  // Clearing all the found files in this Version.
  void ClearFoundFiles();

  // Single-edit undo for building a Version reflecting the state *before* the
  // most recent `Apply()`. On a valid->invalid negative edge,
  // `RollbackLastApply()` reverts the builder to the pre-edit state (so
  // `SaveTo`/`LoadTableHandlers` build the pre-edit Version), then
  // `RedoLastApply()` restores the post-edit state to continue replay.
  // `CommitLastApply()` finalizes the most recent `Apply()` (freeing files
  // whose deletion was deferred) and must be called once per `Apply()`; it is a
  // no-op if there is nothing pending. This replaces the previous per-edit
  // whole-Rep save-point copy, which was quadratic over a MANIFEST.
  void RollbackLastApply();
  void RedoLastApply();
  void CommitLastApply();

  //======= End of APIs only used by VersionEditPointInTime==========//

 private:
  friend class VersionSet;

  // Every base field read by CheckConsistency() must remain unchanged through
  // the last save call (SaveTo(), or SaveBlobFilesAndCheckTo() after
  // SaveTableFilesTo()). Call this only with the DB mutex held, on a builder
  // local to a single MANIFEST batch. The batch may release the DB mutex
  // between the save calls, because these fields do not change on installed
  // files.
  Status ApplyForManifestWrite(const VersionEdit* edit);

  class Rep;
  std::unique_ptr<Rep> rep_;
};

// A VersionBuilder wrapper that keeps the supplied base Version referenced.
// Both construction and destruction require the DB mutex.
class BaseReferencedVersionBuilder {
 public:
  BaseReferencedVersionBuilder(
      ColumnFamilyData* cfd, Version* base_version,
      VersionEditHandler* version_edit_handler = nullptr,
      bool track_found_and_missing_files = false,
      bool allow_incomplete_valid_version = false);
  ~BaseReferencedVersionBuilder();
  VersionBuilder* version_builder() const { return version_builder_.get(); }
  Version* base_version() const { return version_; }

 private:
  std::unique_ptr<VersionBuilder> version_builder_;
  Version* version_;
};
}  // namespace ROCKSDB_NAMESPACE
