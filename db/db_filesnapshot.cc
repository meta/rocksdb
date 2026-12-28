//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/blob/blob_file_meta.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/wal_edit.h"
#include "db/wal_manager.h"
#include "env/file_system_tracer.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "monitoring/instrumented_mutex.h"
#include "options/cf_options.h"
#include "options/db_options.h"
#include "options/options_helper.h"
#include "options/options_parser.h"
#include "port/port.h"
#include "rocksdb/cleanable.h"
#include "rocksdb/env.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/wal_iterator.h"
#include "test_util/sync_point.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Matching TableFileName() behavior
const std::string& CfPathDir(const std::vector<DbPath>& cf_paths,
                             size_t path_id) {
  if (path_id >= cf_paths.size()) {
    assert(false);
    return cf_paths.back().path;
  }
  return cf_paths[path_id].path;
}
}  // namespace

Status DBImpl::FlushForGetLiveFiles(bool force_atomic_flush) {
  FlushOptions flush_opts;
  flush_opts.force_atomic_flush = force_atomic_flush;
  return DBImpl::FlushAllColumnFamilies(flush_opts, FlushReason::kGetLiveFiles);
}

Status DBImpl::GetLiveFiles(std::vector<std::string>& ret,
                            uint64_t* manifest_file_size, bool flush_memtable) {
  *manifest_file_size = 0;

  mutex_.Lock();

  if (flush_memtable) {
    Status status = FlushForGetLiveFiles();
    if (!status.ok()) {
      mutex_.Unlock();
      ROCKS_LOG_ERROR(immutable_db_options_.info_log, "Cannot Flush data %s\n",
                      status.ToString().c_str());
      return status;
    }
  }

  // Make a set of all of the live table and blob files
  std::vector<uint64_t> live_table_files;
  std::vector<uint64_t> live_blob_files;
  for (auto cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped()) {
      continue;
    }
    cfd->current()->AddLiveFiles(&live_table_files, &live_blob_files);
  }

  ret.clear();
  ret.reserve(live_table_files.size() + live_blob_files.size() +
              3);  // for CURRENT + MANIFEST + OPTIONS

  // create names of the live files. The names are not absolute
  // paths, instead they are relative to dbname_.
  for (const auto& table_file_number : live_table_files) {
    ret.emplace_back(MakeTableFileName("", table_file_number));
  }

  for (const auto& blob_file_number : live_blob_files) {
    ret.emplace_back(BlobFileName("", blob_file_number));
  }

  ret.emplace_back(CurrentFileName(""));
  ret.emplace_back(DescriptorFileName("", versions_->manifest_file_number()));
  // In read-only mode the OPTIONS file number is zero when no OPTIONS file
  // exist at all. In this cases we do not record any OPTIONS file in the live
  // file list.
  if (versions_->options_file_number() != 0) {
    ret.emplace_back(OptionsFileName("", versions_->options_file_number()));
  }

  // find length of manifest file while holding the mutex lock
  *manifest_file_size = versions_->manifest_file_size();

  mutex_.Unlock();
  return Status::OK();
}

Status DBImpl::GetSortedWalFiles(VectorWalPtr& files) {
  return GetSortedWalFilesImpl(files,
                               /*need_seqnos*/ true);
}

Status DBImpl::GetSortedWalFilesImpl(VectorWalPtr& files, bool need_seqnos) {
  // Record tracked WALs as a (minimum) cross-check for directory scan
  std::vector<uint64_t> required_by_manifest;

  // If caller disabled deletions, this function should return files that are
  // guaranteed not to be deleted until deletions are re-enabled. We need to
  // wait for pending purges to finish since WalManager doesn't know which
  // files are going to be purged. Additional purges won't be scheduled as
  // long as deletions are disabled (so the below loop must terminate).
  // Also note that we disable deletions anyway to avoid the case where a
  // file is deleted in the middle of the scan, causing IO error.
  Status deletions_disabled = DisableFileDeletions();
  {
    InstrumentedMutexLock l(&mutex_);
    while (pending_purge_obsolete_files_ > 0 || bg_purge_scheduled_ > 0) {
      TEST_SYNC_POINT("DBImpl::GetSortedWalFilesImpl:WaitPurge");
      bg_cv_.Wait();
    }

    // Record tracked WALs as a (minimum) cross-check for directory scan
    const auto& manifest_wals = versions_->GetWalSet().GetWals();
    required_by_manifest.reserve(manifest_wals.size());
    for (const auto& wal : manifest_wals) {
      required_by_manifest.push_back(wal.first);
    }
  }

  // NOTE: need to include archived WALs because needed WALs might have been
  // archived since getting required_by_manifest set
  Status s = wal_manager_.GetSortedWalFiles(files, need_seqnos,
                                            /*include_archived*/ true);

  // DisableFileDeletions / EnableFileDeletions not supported in read-only DB
  if (deletions_disabled.ok()) {
    Status s2 = EnableFileDeletions();
    assert(s2.ok());
    s2.PermitUncheckedError();
  } else {
    assert(deletions_disabled.IsNotSupported());
  }

  if (s.ok()) {
    // Verify includes those required by manifest (one sorted list is superset
    // of the other)
    auto required = required_by_manifest.begin();
    auto included = files.begin();

    while (required != required_by_manifest.end()) {
      if (included == files.end() || *required < (*included)->LogNumber()) {
        // FAIL - did not find
        return Status::Corruption(
            "WAL file " + std::to_string(*required) +
            " required by manifest but not in directory list");
      }
      if (*required == (*included)->LogNumber()) {
        ++required;
        ++included;
      } else {
        assert(*required > (*included)->LogNumber());
        ++included;
      }
    }
  }

  if (s.ok()) {
    size_t wal_count = files.size();
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Number of WAL files %" ROCKSDB_PRIszt " (%" ROCKSDB_PRIszt
                   " required by manifest)",
                   wal_count, required_by_manifest.size());
#ifndef NDEBUG
    std::ostringstream wal_names;
    for (const auto& wal : files) {
      wal_names << wal->PathName() << " ";
    }

    std::ostringstream wal_required_by_manifest_names;
    for (const auto& wal : required_by_manifest) {
      wal_required_by_manifest_names << wal << ".log ";
    }

    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Log files : %s .Log files required by manifest: %s.",
                   wal_names.str().c_str(),
                   wal_required_by_manifest_names.str().c_str());
#endif  // NDEBUG
  }
  return s;
}

Status DBImpl::GetCurrentWalFile(std::unique_ptr<WalFile>* current_wal_file) {
  uint64_t current_logfile_number;
  {
    InstrumentedMutexLock l(&mutex_);
    current_logfile_number = cur_wal_number_;
  }

  return wal_manager_.GetLiveWalFile(current_logfile_number, current_wal_file);
}

Status DBImpl::AppendColumnFamilyDropsToManifest(
    const std::string& manifest_path, uint64_t manifest_size,
    const std::vector<uint32_t>& cf_ids,
    uint64_t committed_options_file_number) {
  const WriteOptions write_options;
  // Snapshot manifest_preallocation_size_ under the DB mutex per VersionSet's
  // contract (the field is mutated by SetDBOptions under this mutex).
  uint64_t preallocation_size = 0;
  {
    InstrumentedMutexLock l(&mutex_);
    preallocation_size = versions_->manifest_preallocation_size_;
  }
  return versions_->AppendColumnFamilyDropsToManifest(
      manifest_path, manifest_size, cf_ids, write_options, preallocation_size,
      committed_options_file_number);
}

Status DBImpl::CreateOptionsFileForSubsetCheckpoint(
    const std::string& checkpoint_dir,
    const SubsetCheckpointOptionsSnapshot& options_snapshot) {
  if (options_snapshot.options_file_number == 0) {
    return Status::OK();
  }

  // The snapshot's CF options are shallow copies that share live pointer
  // sub-options (e.g. RibbonFilterPolicy, whose bloom_before_level is mutated
  // in place by SetOptions). Hold options_mutex_, as WriteOptionsFile does, so
  // SetOptions cannot change them between writing the file and verifying it.
  InstrumentedMutexLock ol(&options_mutex_);

  const std::string options_path =
      OptionsFileName(checkpoint_dir, options_snapshot.options_file_number);
  return PersistRocksDBOptions(
      WriteOptions(), options_snapshot.db_options, options_snapshot.cf_names,
      options_snapshot.cf_options, options_path, fs_.get());
}

thread_local LiveFilesPinRequest* LiveFilesPinRequest::current_ = nullptr;

LiveFilesPinRequest::LiveFilesPinRequest(Cleanable* pin)
    : previous_(current_), pin_(pin) {
  assert(pin_ != nullptr);
  assert(!pin_->HasCleanups());
  current_ = this;
}

LiveFilesPinRequest::~LiveFilesPinRequest() {
  assert(current_ == this);
  current_ = previous_;
}

LiveFilesPinRequest* LiveFilesPinRequest::Take() {
  if (current_ == nullptr || current_->taken_) {
    return nullptr;
  }
  current_->taken_ = true;
  return current_;
}

void LiveFilesPinRequest::Fulfill(Cleanable* pin,
                                  std::unordered_set<std::string> files) {
  pin->DelegateCleanupsTo(pin_);
  pinned_ = true;
  pinned_files_ = std::move(files);
}

bool DBImpl::UsesBlobDirectWriteWithLockHeld() {
  mutex_.AssertHeld();
  for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
    if (!cfd->IsDropped() && cfd->ioptions().enable_blob_direct_write) {
      return true;
    }
  }
  return false;
}

void DBImpl::RecordLiveFilesCaptureSwitchWithLockHeld(
    LiveFilesCapture* capture) {
  mutex_.AssertHeld();
  assert(capture != nullptr);
  if (capture->captured) {
    return;
  }
  // The first WAL that can have a record written after the switch.
  capture->wal_end = cur_wal_number_;
  capture->switch_memtable_ids.clear();
  for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
    if (!cfd->IsDropped()) {
      capture->switch_memtable_ids.emplace_back(cfd->GetID(),
                                                cfd->mem()->GetID());
    }
  }
  capture->switch_external_file_change_count = external_file_change_count_;
  capture->switch_recorded = true;
}

void DBImpl::CaptureLiveFilesWithLockHeld(LiveFilesCapture* capture) {
  mutex_.AssertHeld();
  assert(capture != nullptr);
  if (capture->abandoned || capture->captured) {
    return;
  }
  // The files are the DB at the switch point only if every memtable from
  // before the switch is flushed and no memtable from after it is: each live
  // column family's earliest unflushed memtable must be the one that was its
  // mutable memtable right after the switch. Another flush job can install
  // memtables of this flush together with a later memtable, or flush a column
  // family that this flush did not switch. A column family created after the
  // switch is not in the list. In these cases, do not capture, and
  // CaptureLiveFilesForBlobDirectWrite() flushes again.
  if (capture->switch_recorded &&
      external_file_change_count_ !=
          capture->switch_external_file_change_count) {
    // An ingestion, file deletion, import or column family drop started after
    // the switch. It can add a write that comes after a write still in a
    // memtable.
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Checkpoint with blob direct write: files were ingested, "
                   "deleted or imported, or a column family was dropped, after "
                   "the flush point, flushing again");
    return;
  }
  if (capture->switch_recorded) {
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      if (cfd->IsDropped()) {
        continue;
      }
      auto it = std::find_if(capture->switch_memtable_ids.begin(),
                             capture->switch_memtable_ids.end(),
                             [&](const std::pair<uint32_t, uint64_t>& entry) {
                               return entry.first == cfd->GetID();
                             });
      const uint64_t earliest_unflushed =
          std::min(cfd->imm()->GetEarliestMemTableID(), cfd->mem()->GetID());
      if (it == capture->switch_memtable_ids.end() ||
          earliest_unflushed != it->second) {
        ROCKS_LOG_INFO(immutable_db_options_.info_log,
                       "[%s] Checkpoint with blob direct write: the files do "
                       "not match the flush point, flushing again",
                       cfd->GetName().c_str());
        return;
      }
    }
  }
  for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped()) {
      continue;
    }
    cfd->Ref();
    Version* const version = cfd->current();
    version->Ref();
    capture->versions.emplace_back(cfd, version);
  }
  capture->manifest_number = versions_->manifest_file_number();
  capture->manifest_size = versions_->manifest_file_size();
  capture->options_file_number = versions_->options_file_number();
  if (capture->for_subset_checkpoint) {
    capture->manifest_append_status = versions_->GetManifestAppendBoundary(
        &capture->manifest_append_boundary);
  }
  capture->min_wal_number = MinLogNumberToKeep();
  capture->captured = true;
}

void DBImpl::ReleaseLiveFilesCaptureWithLockHeld(LiveFilesCapture* capture) {
  mutex_.AssertHeld();
  assert(capture != nullptr);
  capture->abandoned = true;
  for (const auto& [cfd, version] : capture->versions) {
    version->Unref();
    cfd->UnrefAndTryDelete();
  }
  capture->versions.clear();
}

// Why a checkpoint or backup with blob direct write works this way: a WAL
// record of a blob direct write holds only a BlobIndex, and its value is in a
// blob file that is not in the MANIFEST until the memtable is flushed. A copy
// of the live files gets only the blob files in the MANIFEST, so a copied WAL
// can refer to a value that the copy does not have. So the checkpoint flushes
// all column families at one point (an atomic flush, also with
// atomic_flush=false), copies the files and the MANIFEST prefix as they are
// right after that flush installs its result, and copies no WAL. Every value
// written before the flush is in the copied files; a write after it is not in
// the copy. A flush that installs later does not change the copy.
//
// The capture must be the DB at the switch point of this flush. At the switch,
// the flush records the mutable memtable of each live column family and
// external_file_change_count_. The files are captured only if each column
// family's earliest unflushed memtable is still that memtable, and no
// ingestion, file deletion, import or column family drop started after the
// switch (CaptureLiveFilesWithLockHeld()). Other cases:
// - No column family has data in a memtable. AtomicFlushMemTablesImpl() then
//   captures the files while it holds the write thread.
// - Another flush job flushed memtables of this flush, maybe together with a
//   later memtable of that column family, or flushed a column family that
//   this flush did not switch. Then this flush installs nothing, or the check
//   above fails, because a copy taken now could have a later write without an
//   earlier write of another column family. The capture then flushes again,
//   at most kMaxLiveFilesCaptureFlushes (10) times, and then returns Busy. The
//   limit stops a checkpoint that other flushes keep overtaking; 10 is a guess
//   that is far above what a normal workload needs.
//
// allow_2pc: a prepared transaction that is not committed is only in the WALs,
// so the copy of a read-write DB also gets the WALs from MinLogNumberToKeep()
// at the capture up to the WAL that the atomic flush switched to
// (LiveFilesCapture::wal_end). AtomicFlushMemTablesImpl() always switches a
// memtable in this case, so that a prepare section written to the WAL that was
// current at the checkpoint is in a WAL before that point. The copied WALs are
// safe to replay without the blob files that the copy does not have:
// - A WriteCommitted prepare section holds raw values, because the write path
//   transforms only batches that go to the memtable.
// - Every other record in them is older than the log number of its column
//   family in the copied MANIFEST, so replay skips it without reading its
//   blob values. A column family that the flush switched has a log number of
//   at least wal_end. A column family that had no data in its memtables has no
//   record at or above its log number.
Status DBImpl::CaptureLiveFilesForBlobDirectWrite(
    const std::shared_ptr<LiveFilesCapture>& capture) {
  mutex_.AssertHeld();
  // WAL tracking expects WALs that this copy does not have: with
  // track_and_verify_wals, the open of a copy without WAL files fails, and
  // with track_and_verify_wals_in_manifest, the copied MANIFEST can record a
  // synced WAL from after the flush. Supporting them (copy the switched-to WAL
  // up to its size at the switch, and capture only while the MANIFEST tracks
  // no synced WAL from after the switch) is a follow-up.
  if (immutable_db_options_.track_and_verify_wals ||
      immutable_db_options_.track_and_verify_wals_in_manifest) {
    return Status::NotSupported(
        std::string("Checkpoint and backup with blob direct write do not "
                    "support ") +
        (immutable_db_options_.track_and_verify_wals
             ? "track_and_verify_wals"
             : "track_and_verify_wals_in_manifest") +
        " yet: the copy has no WAL that the option can verify. Support is a "
        "planned follow-up.");
  }
  if (!lock_wal_owner_thread_id_counts_.empty()) {
    return Status::NotSupported(
        "Blob direct write needs a flush for a checkpoint or backup, which "
        "cannot run while the WAL is locked. Retry with the WAL unlocked.");
  }
  if (read_only_) {
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      if (!cfd->IsDropped() &&
          (!cfd->mem()->IsEmpty() || cfd->imm()->NumNotFlushed() > 0)) {
        return Status::NotSupported(
            "A read-only DB with blob direct write cannot flush the data that "
            "it replayed from its WALs, so it cannot create a checkpoint or "
            "backup. Open the DB read-write.");
      }
    }
    CaptureLiveFilesWithLockHeld(capture.get());
    // The memtables are empty, so every committed write that this DB has
    // replayed is already in the files. The copy gets no WAL, also with
    // allow_2pc, as a read-only checkpoint without blob direct write gets
    // none: a read-only DB has no open WAL writer, so it cannot tell which WAL
    // is complete and synced, and a primary that still writes can extend a WAL
    // or create a new one. So prepared transactions are not in the copy.
    capture->wal_end = capture->min_wal_number;
    return Status::OK();
  }
  static constexpr int kMaxLiveFilesCaptureFlushes = 10;
  for (int flushes = 0; !capture->captured; ++flushes) {
    if (flushes == kMaxLiveFilesCaptureFlushes) {
      return Status::Busy(
          "Blob direct write: other flushes kept overtaking the flush of the "
          "checkpoint or backup. Retry later.");
    }
    mutex_.Unlock();
    // The flush runs also when the caller asked for none, so it does not wait
    // for a write stall to end, like the flushes of error recovery and of
    // ingestion.
    FlushOptions flush_options;
    flush_options.allow_write_stall = true;
    Status s = AtomicFlushMemTablesImpl(
        flush_options, FlushReason::kGetLiveFiles,
        /*provided_candidate_cfds=*/{}, /*entered_write_thread=*/false,
        WriteThreadJoinMode::kBlocking, /*made_progress=*/nullptr, capture);
    // Lets a test install another flush before the DB mutex is taken again.
    // The argument is `capture->captured`; a test can clear it to act as if
    // another flush job took the memtables of this flush.
    TEST_SYNC_POINT_CALLBACK(
        "DBImpl::CaptureLiveFilesForBlobDirectWrite:AfterFlush",
        &capture->captured);
    mutex_.Lock();
    if (!s.ok() && !capture->captured) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log, "Cannot Flush data %s\n",
                      s.ToString().c_str());
      return s;
    }
    // If the files were captured, they are complete, so ignore the status of
    // the flush. It can be an error that has nothing to do with this flush: on
    // a DB that a background error stopped, the wait for the flush returns
    // that error also when no memtable had data and there was nothing to wait
    // for. Without blob direct write, a checkpoint that asks for no flush
    // works on such a DB.
  }
  return Status::OK();
}

Status DBImpl::GetLiveFilesStorageInfo(
    const LiveFilesStorageInfoOptions& opts,
    std::vector<LiveFileStorageInfo>* files) {
  LiveFilesPinRequest* const pin_request = LiveFilesPinRequest::Take();
  return GetLiveFilesStorageInfoImpl(
      opts, /*include_cf_ids=*/{}, files,
      /*excluded_cf_ids=*/nullptr,
      /*options_snapshot=*/nullptr, OwnTablesAndLogs() ? pin_request : nullptr);
}

void DBImpl::PinVersionsWithLock(autovector<Version*> versions,
                                 Cleanable* pin) {
  mutex_.AssertHeld();
  assert(!pin->HasCleanups());
  // A Version ref, not a SuperVersion ref: a SuperVersion would also keep the
  // memtables in memory for the whole backup.
  for (Version* version : versions) {
    // A dropped column family must outlive the Version, as it does for a
    // SuperVersion.
    version->cfd()->Ref();
    version->Ref();
  }
  ++num_live_file_pins_;
  pin->RegisterCleanup(&DBImpl::ReleasePinnedVersions, this,
                       new autovector<Version*>(std::move(versions)));
}

void DBImpl::ReleasePinnedVersions(void* db, void* versions) {
  auto* const db_impl = static_cast<DBImpl*>(db);
  auto* const pinned = static_cast<autovector<Version*>*>(versions);
  db_impl->mutex_.Lock();
  for (Version* version : *pinned) {
    ColumnFamilyData* const cfd = version->cfd();
    version->Unref();
    cfd->UnrefAndTryDelete();
  }
  assert(db_impl->num_live_file_pins_ > 0);
  --db_impl->num_live_file_pins_;
  db_impl->UnlockAndPurgeObsoleteFiles(
      /*sv_to_free=*/nullptr,
      db_impl->immutable_db_options_.avoid_unnecessary_blocking_io);
  delete pinned;
}

Status DBImpl::GetLiveFilesStorageInfoForSubsetCheckpoint(
    const LiveFilesStorageInfoOptions& opts,
    const std::vector<uint32_t>& include_cf_ids,
    std::vector<LiveFileStorageInfo>* files,
    std::vector<uint32_t>* excluded_cf_ids,
    SubsetCheckpointOptionsSnapshot* options_snapshot) {
  // Internal contract: caller must coalesce ids and always include the default
  // CF (it cannot be dropped, so a subset checkpoint without it would produce
  // an unopenable DB). CheckpointImpl enforces this before calling here.
  assert(!include_cf_ids.empty());
  assert(std::find(include_cf_ids.begin(), include_cf_ids.end(),
                   default_cf_handle_->GetID()) != include_cf_ids.end());
  assert(excluded_cf_ids != nullptr);
  assert(options_snapshot != nullptr);
  return GetLiveFilesStorageInfoImpl(opts, include_cf_ids, files,
                                     excluded_cf_ids, options_snapshot,
                                     /*pin_request=*/nullptr);
}

Status DBImpl::CheckNeededWalsListed(
    const std::vector<uint64_t>& needed_wal_numbers,
    const VectorWalPtr& listed_wal_files) {
  std::unordered_set<uint64_t> listed;
  for (const auto& wal : listed_wal_files) {
    if (wal->Type() == kAliveLogFile) {
      listed.insert(wal->LogNumber());
    }
  }
  std::vector<uint64_t> unlisted;
  for (uint64_t number : needed_wal_numbers) {
    if (listed.count(number) == 0) {
      unlisted.push_back(number);
    }
  }
  if (unlisted.empty()) {
    return Status::OK();
  }
  // A WAL that has become obsolete since the state was captured can be gone
  // legitimately if the caller did not disable file deletions, but a WAL is
  // only deleted after it leaves alive_wal_files_.
  InstrumentedMutexLock l(&mutex_);
  for (uint64_t number : unlisted) {
    for (const WalFileNumberSize& wal : alive_wal_files_) {
      if (wal.number == number) {
        return Status::Corruption(
            "Missing WAL file needed by the DB",
            LogFileName(immutable_db_options_.GetWalDir(), number));
      }
    }
  }
  return Status::OK();
}

Status DBImpl::GetLiveFilesStorageInfoImpl(
    const LiveFilesStorageInfoOptions& opts,
    const std::vector<uint32_t>& include_cf_ids,
    std::vector<LiveFileStorageInfo>* files,
    std::vector<uint32_t>* excluded_cf_ids,
    SubsetCheckpointOptionsSnapshot* options_snapshot,
    LiveFilesPinRequest* pin_request) {
  // To avoid returning partial results, only move results to files on success.
  assert(files);
  files->clear();
  std::vector<LiveFileStorageInfo> results;
  assert(include_cf_ids.empty() || pin_request == nullptr);
  // Declared before any mutex_ hold, so a pin dropped on failure is released
  // only after mutex_ is unlocked.
  Cleanable pin_until_success;
  autovector<Version*> pinned_versions;
  std::unordered_set<std::string> pinned_files;

  const bool cf_subset = !include_cf_ids.empty();
  assert(!cf_subset || excluded_cf_ids != nullptr);
  assert(!cf_subset || options_snapshot != nullptr);
  const std::unordered_set<uint32_t> include_cf_id_set(include_cf_ids.begin(),
                                                       include_cf_ids.end());
  // Tracks which requested ids remain to be observed as live under the DB
  // mutex; any id still present after the enumeration was either dropped
  // before or during the checkpoint (race) and must not silently disappear
  // from the checkpoint.
  std::unordered_set<uint32_t> unseen_include_cf_ids = include_cf_id_set;

  // NOTE: This implementation was largely migrated from Checkpoint.

  VectorWalPtr live_wal_files;
  bool flush_memtable = true;
  if (!immutable_db_options_.allow_2pc) {
    if (opts.wal_size_for_flush == std::numeric_limits<uint64_t>::max()) {
      flush_memtable = false;
    } else if (opts.wal_size_for_flush > 0) {
      // FIXME: avoid querying the filesystem for current WAL state
      // If the outstanding WAL files are small, we skip the flush.
      // Don't take archived log size into account when calculating wal
      // size for flush, and don't need to verify consistency with manifest
      // here & now.
      Status wal_s = wal_manager_.GetSortedWalFiles(live_wal_files,
                                                    /* need_seqnos */ false,
                                                    /*include_archived*/ false);

      if (!wal_s.ok()) {
        return wal_s;
      }

      // Don't flush column families if total log size is smaller than
      // log_size_for_flush. We copy the log files instead.
      // We may be able to cover 2PC case too.
      uint64_t total_wal_size = 0;
      for (auto& wal : live_wal_files) {
        assert(wal->Type() == kAliveLogFile);
        total_wal_size += wal->SizeFileBytes();
      }
      if (total_wal_size < opts.wal_size_for_flush) {
        flush_memtable = false;
      }
      live_wal_files.clear();
    }
  }

  // This is a modified version of GetLiveFiles, to get access to more
  // metadata.
  mutex_.Lock();
  // With blob direct write, the checkpoint copies the files of one atomic
  // flush and no WAL (see CaptureLiveFilesForBlobDirectWrite()).
  // Known limitation: without a live column family that uses blob direct
  // write (for example after a reopen with it off), the call takes the path
  // below, which copies WALs. After such a reopen with
  // avoid_flush_during_recovery, the WALs can refer to blob files that are not
  // in the MANIFEST and are not copied, so a copy made without a flush can
  // fail to open ("Column family inconsistency"). A checkpoint or backup with
  // a flush (log_size_for_flush=0, or flush_before_backup=true) avoids it.
  std::shared_ptr<LiveFilesCapture> capture;
  if (UsesBlobDirectWriteWithLockHeld()) {
    capture = std::make_shared<LiveFilesCapture>();
    capture->for_subset_checkpoint = cf_subset;
    Status capture_s = CaptureLiveFilesForBlobDirectWrite(capture);
    if (!capture_s.ok()) {
      ReleaseLiveFilesCaptureWithLockHeld(capture.get());
      mutex_.Unlock();
      return capture_s;
    }
    flush_memtable = true;
  } else if (flush_memtable) {
    const bool wal_locked = !lock_wal_owner_thread_id_counts_.empty();
    if (wal_locked && !has_unpersisted_data_.load(std::memory_order_relaxed)) {
      ROCKS_LOG_INFO(
          immutable_db_options_.info_log,
          "Skipping FlushForGetLiveFiles while WAL is locked and all data is "
          "already persisted");
    } else {
      Status status = FlushForGetLiveFiles(opts.atomic_flush);
      if (!status.ok()) {
        mutex_.Unlock();
        ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                        "Cannot Flush data %s\n", status.ToString().c_str());
        return status;
      }
    }
  }
  // Releases the captured Versions on every return below that holds the DB
  // mutex. The capture is released before the mutex is unlocked.
  auto release_capture = [&]() {
    if (capture != nullptr) {
      ReleaseLiveFilesCaptureWithLockHeld(capture.get());
    }
  };

  // Make a set of all of the live table and blob files
  std::vector<std::pair<ColumnFamilyData*, Version*>> live_versions;
  if (capture != nullptr) {
    live_versions = capture->versions;
  } else {
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      live_versions.emplace_back(cfd, cfd->current());
    }
  }
  for (const auto& [cfd, version] : live_versions) {
    // A column family in the capture is listed even if it was dropped after
    // the capture (see LiveFilesCapture::versions).
    if (capture == nullptr && cfd->IsDropped()) {
      continue;
    }
    if (cf_subset &&
        include_cf_id_set.find(cfd->GetID()) == include_cf_id_set.end()) {
      excluded_cf_ids->push_back(cfd->GetID());
      continue;
    }
    if (cf_subset) {
      unseen_include_cf_ids.erase(cfd->GetID());
    }
    if (pin_request != nullptr) {
      // Pin the Version whose files are listed: the captured Version with blob
      // direct write, which can be older than cfd->current().
      pinned_versions.push_back(version);
    }
    const size_t first_result_of_cf = results.size();
    VersionStorageInfo& vsi = *version->storage_info();
    auto& cf_paths = cfd->ioptions().cf_paths;

    auto GetDir = [&](size_t path_id) { return CfPathDir(cf_paths, path_id); };

    for (int level = 0; level < vsi.num_levels(); ++level) {
      const auto& level_files = vsi.LevelFiles(level);
      for (const auto& meta : level_files) {
        assert(meta);

        results.emplace_back();
        LiveFileStorageInfo& info = results.back();

        info.relative_filename = MakeTableFileName(meta->fd.GetNumber());
        info.directory = GetDir(meta->fd.GetPathId());
        info.file_number = meta->fd.GetNumber();
        info.file_type = kTableFile;
        info.size = meta->fd.GetFileSize();
        if (opts.include_checksum_info) {
          info.file_checksum_func_name = meta->file_checksum_func_name;
          info.file_checksum = meta->file_checksum;
          if (info.file_checksum_func_name.empty()) {
            info.file_checksum_func_name = kUnknownFileChecksumFuncName;
            info.file_checksum = kUnknownFileChecksum;
          }
        }
        info.temperature = meta->temperature;
      }
    }
    const auto& blob_files = vsi.GetBlobFiles();
    for (const auto& meta : blob_files) {
      assert(meta);

      results.emplace_back();
      LiveFileStorageInfo& info = results.back();

      info.relative_filename = BlobFileName(meta->GetBlobFileNumber());
      info.directory = GetDir(/* path_id */ 0);
      info.file_number = meta->GetBlobFileNumber();
      info.file_type = kBlobFile;
      info.size = meta->GetBlobFileSize();
      if (opts.include_checksum_info) {
        info.file_checksum_func_name = meta->GetChecksumMethod();
        info.file_checksum = meta->GetChecksumValue();
        if (info.file_checksum_func_name.empty()) {
          info.file_checksum_func_name = kUnknownFileChecksumFuncName;
          info.file_checksum = kUnknownFileChecksum;
        }
      }
      // TODO?: info.temperature
    }
    if (pin_request != nullptr) {
      for (size_t i = first_result_of_cf; i < results.size(); ++i) {
        pinned_files.insert(results[i].directory + "/" +
                            results[i].relative_filename);
      }
    }
  }

  // Release-build validation: every id the subset-checkpoint caller asked for
  // must have been observed as live under the mutex. If any is missing, it was
  // dropped before we ran (stale handle) or lost a race with a concurrent
  // drop; either way the checkpoint would silently omit it, violating the
  // caller's contract that the checkpoint contains the requested CFs.
  if (cf_subset && !unseen_include_cf_ids.empty()) {
    release_capture();
    mutex_.Unlock();
    return Status::InvalidArgument(
        "Requested column family id was not live at checkpoint time");
  }

  if (cf_subset) {
    assert(options_snapshot != nullptr);
    assert(excluded_cf_ids != nullptr);
    *options_snapshot = SubsetCheckpointOptionsSnapshot();
    if (!excluded_cf_ids->empty()) {
      options_snapshot->options_file_number = versions_->NewFileNumber();
      options_snapshot->commit_options_file_number =
          versions_->has_committed_options_file_number();
      options_snapshot->db_options =
          BuildDBOptions(immutable_db_options_, mutable_db_options_);
      // The same column families as the listing above: with a capture, the
      // captured ones, also one that was dropped after the capture (see
      // LiveFilesCapture::versions).
      for (const auto& [cfd, version] : live_versions) {
        assert(cfd != nullptr);
        if ((capture != nullptr || !cfd->IsDropped()) &&
            include_cf_id_set.find(cfd->GetID()) != include_cf_id_set.end()) {
          options_snapshot->cf_names.push_back(cfd->GetName());
          options_snapshot->cf_options.push_back(cfd->GetLatestCFOptions());
        }
      }
    }
  }

  // Close() sets new_pins_blocked_ under mutex_ once it has seen no pins.
  if (pin_request != nullptr && !new_pins_blocked_) {
    PinVersionsWithLock(std::move(pinned_versions), &pin_until_success);
  }

  // Capture some final info before releasing mutex
  const uint64_t manifest_number = capture != nullptr
                                       ? capture->manifest_number
                                       : versions_->manifest_file_number();
  uint64_t manifest_size = capture != nullptr ? capture->manifest_size
                                              : versions_->manifest_file_size();
  // A subset checkpoint uses the captured append boundary only if it excludes
  // a column family. Read the status here in any case, so it is checked.
  bool capture_append_ok = true;
  if (capture != nullptr && capture->manifest_append_status.has_value()) {
    capture_append_ok = capture->manifest_append_status->ok();
  }
  if (cf_subset && !excluded_cf_ids->empty()) {
    Status manifest_s;
    if (capture != nullptr) {
      assert(capture->manifest_append_status.has_value());
      if (!capture_append_ok) {
        manifest_s = *capture->manifest_append_status;
      }
      manifest_size = capture->manifest_append_boundary;
    } else {
      manifest_s = versions_->GetManifestAppendBoundary(&manifest_size);
    }
    if (!manifest_s.ok()) {
      release_capture();
      mutex_.Unlock();
      return manifest_s;
    }
  }
  release_capture();
  const uint64_t options_number = capture != nullptr
                                      ? capture->options_file_number
                                      : versions_->options_file_number();
  // With blob direct write, the copy gets only the WALs of the capture, and
  // only with allow_2pc (see CaptureLiveFilesForBlobDirectWrite()).
  const uint64_t min_log_num =
      capture != nullptr ? capture->min_wal_number : MinLogNumberToKeep();
  // Ensure consistency with manifest for track_and_verify_wals_in_manifest
  const uint64_t max_log_num =
      capture != nullptr ? capture->wal_end - 1 : cur_wal_number_;
  // The WALs that the state captured above still needs, which must all be in
  // the WAL directory listing below
  std::vector<uint64_t> needed_wal_numbers;
  for (const WalFileNumberSize& wal : alive_wal_files_) {
    if (wal.number >= min_log_num && wal.number <= max_log_num) {
      needed_wal_numbers.push_back(wal.number);
    }
  }

  if (options_number != 0) {
    // A concurrent SetOptions() may otherwise delete this OPTIONS file before
    // its size is read below, even when the caller has not disabled deletions.
    DisableFileDeletionsWithLock().PermitUncheckedError();
  }
  mutex_.Unlock();

  uint64_t options_size = 0;
  if (options_number != 0) {
    // File deletions must be disabled by callers while they copy this snapshot.
    // The number belongs to the MANIFEST/CF snapshot captured above, while the
    // immutable file's size can be read without holding the DB mutex.
    TEST_SYNC_POINT("DBImpl::GetLiveFilesStorageInfo:BeforeOptionsFileSize");
    Status options_s = GetEnv()->GetFileSize(
        OptionsFileName(GetName(), options_number), &options_size);
    {
      // Not EnableFileDeletions(): read-only DB implementations override it to
      // return NotSupported without undoing DisableFileDeletionsWithLock().
      InstrumentedMutexLock l(&mutex_);
      assert(disable_delete_obsolete_files_ > 0);
      --disable_delete_obsolete_files_;
    }
    if (!options_s.ok()) {
      return options_s;
    }
  }

  std::string manifest_fname = DescriptorFileName(manifest_number);
  {  // MANIFEST
    results.emplace_back();
    LiveFileStorageInfo& info = results.back();

    info.relative_filename = manifest_fname;
    info.directory = GetName();
    info.file_number = manifest_number;
    info.file_type = kDescriptorFile;
    info.size = manifest_size;
    info.trim_to_size = true;
    if (opts.include_checksum_info) {
      info.file_checksum_func_name = kUnknownFileChecksumFuncName;
      info.file_checksum = kUnknownFileChecksum;
    }
  }

  {  // CURRENT
    results.emplace_back();
    LiveFileStorageInfo& info = results.back();

    info.relative_filename = kCurrentFileName;
    info.directory = GetName();
    info.file_type = kCurrentFile;
    // CURRENT could be replaced so we have to record the contents as needed.
    info.replacement_contents = manifest_fname + "\n";
    info.size = manifest_fname.size() + 1;
    if (opts.include_checksum_info) {
      info.file_checksum_func_name = kUnknownFileChecksumFuncName;
      info.file_checksum = kUnknownFileChecksum;
    }
  }

  // In read-only mode the OPTIONS file number is zero when no OPTIONS file
  // exist at all. In this cases we do not record any OPTIONS file in the live
  // file list.
  if (options_number != 0) {
    results.emplace_back();
    LiveFileStorageInfo& info = results.back();

    info.relative_filename = OptionsFileName(options_number);
    info.directory = GetName();
    info.file_number = options_number;
    info.file_type = kOptionsFile;
    info.size = options_size;
    if (opts.include_checksum_info) {
      info.file_checksum_func_name = kUnknownFileChecksumFuncName;
      info.file_checksum = kUnknownFileChecksum;
    }
  }

  // Some legacy testing stuff  TODO: carefully clean up obsolete parts
  TEST_SYNC_POINT("CheckpointImpl::CreateCheckpoint:FlushDone");

  TEST_SYNC_POINT("CheckpointImpl::CreateCheckpoint:SavedLiveFiles1");
  TEST_SYNC_POINT("CheckpointImpl::CreateCheckpoint:SavedLiveFiles2");

  // FlushWAL is required to ensure we can physically copy everything
  // logically written to the WAL. (Sync not strictly required for
  // active WAL to be copied rather than hard linked, even when
  // Checkpoint guarantees that the copied-to file is sync-ed. Plus we can't
  // help track_and_verify_wals_in_manifest after manifest_size is
  // already determined.)
  Status s = FlushWAL(/*sync=*/false);
  if (s.IsNotSupported()) {  // read-only DB or similar
    s = Status::OK();
  }

  TEST_SYNC_POINT("CheckpointImpl::CreateCustomCheckpoint:AfterGetLive1");
  TEST_SYNC_POINT("CheckpointImpl::CreateCustomCheckpoint:AfterGetLive2");

  // Even after WAL flush, there could be multiple WALs that are not
  // fully synced. Although the output DB of a Checkpoint or Backup needs
  // to be fully synced on return, we don't strictly need to sync this
  // DB (the input DB). If we allow Checkpoint to hard link an inactive
  // WAL that isn't fully synced, that could result in an insufficiently
  // sync-ed Checkpoint. Here we get the set of WALs that are potentially
  // unsynced or still being written to, to prevent them from being hard
  // linked. Enforcing max_log_num from above ensures any new WALs after
  // GetOpenWalSizes() and before GetSortedWalFiles() are not included in
  // the results.
  // NOTE: we might still hard link a file that is open for writing, even
  // if we don't do any more writes to it.
  //
  // In a step toward reducing unnecessary file metadata queries, we also
  // get and use our known flushed sizes for those WALs.
  // FIXME: eventually we should not be using filesystem queries at all for
  // the required set of WAL files.
  //
  // However for recycled log files, we just copy the whole file,
  // for better or worse.
  //
  std::map<uint64_t, uint64_t> open_wal_number_to_size;
  bool recycling_log_files = immutable_db_options_.recycle_log_file_num > 0;
  if (s.ok() && !recycling_log_files) {
    s = GetOpenWalSizes(open_wal_number_to_size);
  }

  // [old comment] If we have more than one column family, we also need to get
  // WAL files.
  if (s.ok()) {
    // FIXME: avoid querying the filesystem for current WAL state
    s = GetSortedWalFilesImpl(live_wal_files,
                              /* need_seqnos */ false);
  }
  if (s.ok()) {
    s = CheckNeededWalsListed(needed_wal_numbers, live_wal_files);
  }
  if (!s.ok()) {
    return s;
  }

  size_t wal_count = live_wal_files.size();
  // Link WAL files. Copy exact size of last one because it is the only one
  // that has changes after the last flush.
  auto wal_dir = immutable_db_options_.GetWalDir();
  // With blob direct write and without allow_2pc, the copy has every value in
  // its files (see CaptureLiveFilesForBlobDirectWrite()) and gets no WAL.
  if (capture != nullptr &&
      (!immutable_db_options_.allow_2pc || capture->wal_end <= min_log_num)) {
    wal_count = 0;
  }
  for (size_t i = 0; s.ok() && i < wal_count; ++i) {
    if ((live_wal_files[i]->Type() == kAliveLogFile) &&
        (!flush_memtable || live_wal_files[i]->LogNumber() >= min_log_num) &&
        live_wal_files[i]->LogNumber() <= max_log_num) {
      results.emplace_back();
      LiveFileStorageInfo& info = results.back();
      auto f = live_wal_files[i]->PathName();
      assert(!f.empty() && f[0] == '/');
      info.relative_filename = f.substr(1);
      info.directory = wal_dir;
      info.file_number = live_wal_files[i]->LogNumber();
      info.file_type = kWalFile;
      if (recycling_log_files) {
        info.size = live_wal_files[i]->SizeFileBytes();
        // Recyclable WAL files must be copied instead of hard linked
        info.trim_to_size = true;
      } else {
        auto it = open_wal_number_to_size.find(info.file_number);
        if (it == open_wal_number_to_size.end()) {
          // Known fully synced and no future writes (in part from
          // max_log_num check). Ok to hard link
          info.size = live_wal_files[i]->SizeFileBytes();
          assert(!info.trim_to_size);
        } else {
          // Marked as (possibly) still open -> use our known flushed size
          // and force file copy instead of hard link
          info.size = it->second;
          info.trim_to_size = true;
          // FIXME: this is needed as long as db_stress uses
          // SetReadUnsyncedData(false), because it will only be able to
          // copy the synced portion of the WAL, which under
          // SetReadUnsyncedData(false) is given by the reported file size.
          info.size = std::min(info.size, live_wal_files[i]->SizeFileBytes());
        }
      }
      if (opts.include_checksum_info) {
        info.file_checksum_func_name = kUnknownFileChecksumFuncName;
        info.file_checksum = kUnknownFileChecksum;
      }
    }
  }

  if (s.ok()) {
    // Only move results to output on success.
    *files = std::move(results);
    if (pin_until_success.HasCleanups()) {
      pin_request->Fulfill(&pin_until_success, std::move(pinned_files));
    }
  }
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
