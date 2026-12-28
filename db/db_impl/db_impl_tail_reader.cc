//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/db_impl/db_impl_tail_reader.h"

#include <algorithm>
#include <cinttypes>
#include <climits>
#include <limits>
#include <string>

#include "db/version_set.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "monitoring/statistics_impl.h"
#include "rocksdb/comparator.h"
#include "rocksdb/metadata.h"
#include "test_util/sync_point.h"
#include "util/defer.h"
#include "util/hash_containers.h"
#include "util/stop_watch.h"

namespace ROCKSDB_NAMESPACE {

DBImplTailReader::DBImplTailReader(const DBOptions& db_options,
                                   std::unique_ptr<Env>&& env,
                                   const std::string& dbname,
                                   std::string src_path)
    : DBImplFollower(db_options, std::move(env), dbname, std::move(src_path)) {
  tail_reader_mode_ = true;
}

Status DBImplTailReader::SealAtFence(const SealAtFenceOptions& options,
                                     const FenceToken& token) {
  StopWatch sw(immutable_db_options_.clock, stats_, TAIL_READER_SEAL_MICROS);
  bool inserted = false;
  if (options.wait_for_install) {
    // A bulk seal follows the seal of the fence before the bulk load, with no
    // record in between (see SealAtFenceOptions::wait_for_install). The reader
    // uses the writer's rule for a fence-step ingestion
    // (DBImpl::CheckFenceStepIngestion()): nothing may be written since the
    // newest fence step, which is the last successful seal or the end of the
    // open (FinishOpen()). It compares sequence numbers, not memtables, because
    // a write that fills a memtable can be followed by a write group with no
    // record that seals the full memtable and leaves the mutable one empty.
    // Catch-up passes never change LastSequence(). The MANIFEST apply code
    // (VersionEditHandler::CheckIterationResult()) can only raise it to a
    // writer sequence number. Writer sequence numbers stay below
    // reader_seqno_base, and the reader's LastSequence() is at least
    // reader_seqno_base - 1 from the end of the open on. This check does not
    // see a write that races with the seal.
    InstrumentedMutexLock l(&mutex_);
    if (!newest_fence_step_sequence_.has_value() ||
        versions_->LastSequence() != *newest_fence_step_sequence_) {
      return Status::InvalidArgument(
          "SealAtFenceOptions::wait_for_install needs a seal or the open "
          "right before it, with no write in between");
    }
    // Check the ordinal before F_b is recorded, as SealAtFenceImpl() does.
    // Otherwise a catch-up pass between the insert and that check could
    // stop writes for a bulk fence at or below the reader position, and if
    // another thread is blocked in a write, the seal would then wait behind
    // it until shutdown.
    const std::optional<uint64_t> newest = NewestFenceOrdinal();
    if (newest.has_value() && token.ordinal <= *newest) {
      return Status::InvalidArgument(
          "Fence ordinal must be larger than the previous fence ordinal");
    }
    // Record the bulk fence F_b (see SealAtFenceOptions::wait_for_install)
    // before the seal moves the reader position to it. When the reader has
    // not sealed F_b yet, the position check holds the bulk unit until the
    // seal, so no catch-up pass can install F_b or see it as a fence that was
    // not bulk sealed. UpdateWriteStop() stops writes only for a bulk fence at
    // or below the reader position, so nothing stops writes before the seal.
    inserted = bulk_fence_ordinals_.insert(token.ordinal).second;
  }
  TEST_SYNC_POINT("DBImplTailReader::SealAtFence:BeforeSeal");
  Status s = SealAtFenceImpl(token.ordinal, token.payload);
  if (options.wait_for_install) {
    InstrumentedMutexLock l(&mutex_);
    if (!s.ok() && inserted) {
      bulk_fence_ordinals_.erase(token.ordinal);
    }
    // Writes that the application issues after this call returns stop until
    // the catch-up installs the writer state of this fence (the bulk write
    // stop).
    UpdateWriteStop();
  }
  if (s.ok()) {
    // The seal can make a held writer token installable; run the catch-up
    // now instead of at the next period.
    WakeCatchUp();
  }
  return s;
}

const Snapshot* DBImplTailReader::GetSnapshot() {
  auto* snapshot = new TailReaderSnapshot();
  {
    // Every SuperVersion store holds tail_pub_mu_ (see DBImpl::tail_pub_mu_),
    // so no seal and no install publishes between the column families, and
    // they show one point of the stream. GetSnapshot() does not wait for the
    // DB mutex. It walks the column family set without the DB mutex. That is
    // safe because the column family set never changes after the open: the
    // reader cannot create or drop column families, and the catch-up stops on
    // a writer column family add or drop.
    MutexLock l(&tail_pub_mu_);
    TEST_SYNC_POINT("DBImplTailReader::GetSnapshot:Locked");
    // As base DBImpl::GetSnapshot() does, return nullptr when a memtable does
    // not support snapshots. Only a custom MemTableRep can do that, because
    // the open rejects inplace_update_support. The memtable type of a column
    // family never changes. The SuperVersion is read inside this hold, the
    // same as below. Its mutable memtable is always a MemTable.
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      if (!cfd->IsDropped() && cfd->initialized() &&
          !static_cast_with_check<MemTable>(cfd->GetSuperVersion()->mem)
               ->IsSnapshotSupported()) {
        delete snapshot;
        return nullptr;
      }
    }
    // The sequence number and the SuperVersions must describe the same point.
    // The sequence number is read inside this hold, so no seal and no install
    // can change the SuperVersions between this read and the references
    // below. A write that finished before this read is visible. Later reader
    // writes get larger sequence numbers, so the snapshot hides them. Those
    // writes go into the pinned mutable memtable until the next seal switches
    // it.
    snapshot->number_ = versions_->LastSequence();
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      if (!cfd->IsDropped() && cfd->initialized()) {
        // Guards later edits of this function: every reference must be taken
        // inside this hold, or reads at the snapshot can mix column families
        // from before and after a seal or an install.
        tail_pub_mu_.AssertHeld();
        snapshot->super_versions.emplace(cfd->GetID(),
                                         cfd->GetSuperVersion()->Ref());
      }
    }
  }
  MutexLock l(&snapshots_mu_);
  live_snapshots_.insert(snapshot);
  return snapshot;
}

void DBImplTailReader::ReleaseSnapshot(const Snapshot* snapshot) {
  if (snapshot == nullptr) {
    return;
  }
  bool live;
  {
    MutexLock l(&snapshots_mu_);
    live = live_snapshots_.erase(snapshot) > 0;
  }
  if (!live) {
    // Not a live snapshot of this reader. Log after the unlock, so that the
    // log I/O does not block reads at a snapshot.
    ROCKS_LOG_WARN(immutable_db_options_.info_log,
                   "Tail reader: ReleaseSnapshot() of a snapshot that is "
                   "not a live snapshot of this reader");
    assert(false);
    return;
  }
  auto* reader_snapshot =
      static_cast_with_check<const TailReaderSnapshot>(snapshot);
  for (const auto& [cf_id, sv] : reader_snapshot->super_versions) {
    CleanupSuperVersion(sv);
  }
  delete reader_snapshot;
}

void DBImplTailReader::ReleaseLeftoverSnapshots() {
  std::vector<const Snapshot*> leftover;
  {
    MutexLock l(&snapshots_mu_);
    leftover.assign(live_snapshots_.begin(), live_snapshots_.end());
  }
  if (!leftover.empty()) {
    ROCKS_LOG_WARN(immutable_db_options_.info_log,
                   "Tail reader closes with %" ROCKSDB_PRIszt
                   " unreleased snapshots",
                   leftover.size());
  }
  for (const Snapshot* snapshot : leftover) {
    ReleaseSnapshot(snapshot);
  }
}

Status DBImplTailReader::ResolveSnapshotForRead(const ReadOptions& read_options,
                                                ColumnFamilyData* cfd,
                                                SuperVersion** pinned_sv,
                                                SequenceNumber* snapshot_seq) {
  *pinned_sv = nullptr;
  if (read_options.snapshot == nullptr) {
    return Status::OK();
  }
  {
    MutexLock l(&snapshots_mu_);
    if (live_snapshots_.count(read_options.snapshot) == 0) {
      return Status::NotSupported(
          "Tail reader: the snapshot is not a live snapshot of this reader");
    }
  }
  // The caller keeps the snapshot alive during the read.
  auto* reader_snapshot =
      static_cast_with_check<const TailReaderSnapshot>(read_options.snapshot);
  UnorderedMap<uint32_t, SuperVersion*>::const_iterator it =
      reader_snapshot->super_versions.find(cfd->GetID());
  if (it == reader_snapshot->super_versions.end()) {
    return Status::InvalidArgument(
        "Tail reader: the column family is not part of the snapshot");
  }
  *pinned_sv = it->second;
  *snapshot_seq = reader_snapshot->number_;
  return Status::OK();
}

Status DBImplTailReader::GetLatestFence(FenceToken* token) {
  if (token == nullptr) {
    return Status::InvalidArgument("token must not be nullptr");
  }
  InstrumentedMutexLock l(&mutex_);
  if (!installed_token_.has_value()) {
    return Status::NotFound("No fence token is installed");
  }
  *token = *installed_token_;
  return Status::OK();
}

void DBImplTailReader::OnUnitRead(const std::vector<VersionEdit>& unit) {
  mutex_.AssertHeld();
  // Background: the reader links a writer file into its own directory, so
  // that the writer's purge does not remove a file the reader uses (see the
  // follower). A base follower links a file when it applies the record that
  // adds it. The gate can hold a unit for many fences, and the writer can
  // compact the unit's files away meanwhile, so the reader links them as soon
  // as it reads the unit. It keeps the links until no unit, builder or
  // installed Version needs them. A failed link (the writer deleted the file)
  // is not an error here: the file counts as missing when the unit is applied.
  //
  // The link is made by GetFileSize() below: the follower's file system
  // (OnDemandFileSystem) hard-links a table file from the writer directory
  // when the reader directory does not have it. The size itself is not used.
  //
  // A permanent gate hold (any status other than Incomplete) lasts until a
  // reopen or until a MANIFEST switch drops it, so the units behind it never
  // install: do not link their files. Incomplete can end without a reopen: the
  // writer is ahead, or a flush without a token waits for its token.
  if (last_gate_status_.has_value() && !last_gate_status_->IsIncomplete()) {
    return;
  }
  const UnorderedSet<uint64_t>& protected_files =
      versions_->protected_table_files();
  for (const VersionEdit& edit : unit) {
    for (const auto& level_and_file : edit.GetNewFiles()) {
      const FileDescriptor& fd = level_and_file.second.fd;
      if (protected_files.count(fd.GetNumber()) > 0) {
        continue;
      }
      uint64_t size = 0;
      const IOStatus io_s =
          fs_->GetFileSize(TableFileName(immutable_db_options_.db_paths,
                                         fd.GetNumber(), fd.GetPathId()),
                           IOOptions(), &size, nullptr);
      if (!io_s.ok()) {
        ROCKS_LOG_DEBUG(immutable_db_options_.info_log,
                        "Tail reader: cannot link file %" PRIu64 ": %s",
                        fd.GetNumber(), io_s.ToString().c_str());
      }
      versions_->AddProtectedTableFile(fd.GetNumber());
    }
  }
}

Status DBImplTailReader::CheckUnit(const std::vector<VersionEdit>& unit,
                                   bool is_full_state, bool in_run) {
  hold_waits_for_token_ = false;
  // The checks of a run (`in_run` = true) set full_state_seen_in_run_ when
  // the run holds a full state. The next check with `in_run` = false, which
  // in DrainHeldUnits() is the run's tokened unit, moves it to
  // checking_run_end_with_full_state_, so that this unit marks the install as
  // an ingestion (install_marks_ingestion_, set in CheckUnitImpl()).
  if (!in_run) {
    checking_run_end_with_full_state_ = full_state_seen_in_run_;
    full_state_seen_in_run_ = false;
  }
  Status s = CheckUnitImpl(unit, is_full_state, in_run);
  if (!s.ok()) {
    last_gate_status_ = s;
  }
  return s;
}

Status DBImplTailReader::CheckUnitImpl(const std::vector<VersionEdit>& unit,
                                       bool is_full_state, bool in_run) {
  mutex_.AssertHeld();
  const SequenceNumber base = immutable_db_options_.reader_seqno_base;
  std::optional<FenceToken> token;
  bool adds_files = false;
  bool deletes_files = false;
  bool adds_ingested_files = false;
  // A trivial move or refit deletes and adds the same file number; that is
  // not a bulk load, even when the file was ingested.
  UnorderedSet<uint64_t> deleted_numbers;
  for (const VersionEdit& e : unit) {
    for (const auto& [level, number] : e.GetDeletedFiles()) {
      deleted_numbers.insert(number);
    }
  }
  for (const VersionEdit& e : unit) {
    // The reader seals and retires a fixed set of column families. During the
    // open, the MANIFEST still lists them. The full state of a new MANIFEST
    // restates each column family with an add record, which is allowed for a
    // column family that the reader has.
    if (open_finished_ && e.IsColumnFamilyManipulation() &&
        !(is_full_state && e.IsColumnFamilyAdd() &&
          versions_->GetColumnFamilySet()->GetColumnFamily(
              e.GetColumnFamily()) != nullptr)) {
      return Status::NotSupported(
          "Tail reader: the writer added or dropped a column family");
    }
    // The two sequence number checks below return Corruption. The
    // reader_seqno_base guard of a fence-mode writer keeps its writes below
    // the base, but it does not check ingested files: an ingestion can give a
    // file a sequence number at or above the base. With the default base
    // (2^55), the writer would first have to use 2^55 sequence numbers, so in
    // practice these holds mean a damaged or foreign MANIFEST. The open checks
    // the sequence numbers of the state it ends with (FinishOpen()).
    if (open_finished_ && e.HasLastSequence() && e.GetLastSequence() >= base) {
      return Status::Corruption(
          "Tail reader: a writer sequence number reaches reader_seqno_base");
    }
    for (const auto& [level, f] : e.GetNewFiles()) {
      if (open_finished_ && f.fd.largest_seqno >= base) {
        return Status::Corruption(
            "Tail reader: a writer file reaches reader_seqno_base");
      }
      adds_ingested_files = adds_ingested_files ||
                            ((f.data_file_provenance & kProvenanceOriginMask) ==
                                 DataFileProvenanceForOrigin(
                                     DataFileProvenance::Origin::kIngestion) &&
                             deleted_numbers.count(f.fd.GetNumber()) == 0);
      adds_files = true;
    }
    deletes_files = deletes_files || !e.GetDeletedFiles().empty();
    if (e.HasFenceToken()) {
      if (token.has_value() && token->ordinal != e.GetFenceOrdinal()) {
        return Status::Corruption(
            "Tail reader: the edits of one atomic group have different fence "
            "tokens");
      }
      token = FenceToken{e.GetFenceOrdinal(), e.GetFencePayload()};
    }
  }
  // An ingestion without a fence token is not a fence-step bulk load, so the
  // reader cannot install it (see the bulk fence check below). A fence-mode
  // writer rejects such an ingestion, so only a writer that is not in fence
  // mode reaches this check.
  // The full state of a new MANIFEST restates every file, also files that
  // were ingested long ago, so this rule does not apply to it.
  if (open_finished_ && adds_ingested_files && !is_full_state &&
      !token.has_value()) {
    return Status::NotSupported(
        "Tail reader: the writer ingested files (bulk load) without a fence "
        "token");
  }
  // The full state of a new writer MANIFEST (`is_full_state`) is one unit. Two
  // rules above have an exception for it: its column family add records, and
  // its ingested files. From here on, it is checked in this order:
  // 1. No token: Corruption.
  // 2. During the open (before FinishOpen()): OK, as every tokened unit.
  // 3. Token below the applied token: Corruption.
  // 4. In a run (`in_run` = true): noted in full_state_seen_in_run_, and OK.
  //    The check of the run's tokened unit decides.
  // 5. Does not restate the applied state (FullStateRestatesAppliedState()):
  //    Incomplete. It waits for the next token.
  // 6. Token equal to the applied token: allowed, because it restates it.
  // 7. Token above the reader position: Incomplete.
  // 8. Token equal to the installed token: OK, and the install retires
  //    nothing.
  // 9. Otherwise: the bulk rule is skipped, then the fence group check runs,
  //    and the install is ingestion-marked (install_marks_ingestion_).
  if (!token.has_value() && is_full_state) {
    return Status::Corruption(
        "Tail reader: the full state of a new writer MANIFEST has no fence "
        "token");
  }
  if (!token.has_value()) {
    // A unit that adds files and deletes none is a writer flush without a
    // token: its data is after the newest fence. It waits for the next
    // tokened unit. A unit that deletes files applies at once: compactions,
    // trivial moves and refits rewrite files that the reader has already
    // installed, because units apply in order. Fence mode rejects
    // DeleteFilesInRanges() and FIFO compaction (DBOptions::fence_mode), so
    // the only unit that deletes and adds nothing is a compaction with empty
    // output, whose input files are already installed too. Before the open
    // has applied a token, the data belongs to the first fence, so it applies
    // (without a token, FinishOpen() returns TryAgain).
    const bool after_token =
        open_finished_ || versions_->latest_fence_token().has_value();
    if (adds_files && !deletes_files && !in_run && after_token) {
      hold_waits_for_token_ = true;
      return Status::Incomplete(
          "Tail reader: writer data without a fence token waits for its "
          "token");
    }
    return Status::OK();
  }
  // The open applies every tokened unit, so that it ends at the newest token.
  if (!open_finished_) {
    return Status::OK();
  }
  // A full state with a token below the applied one cannot come from the
  // writer that the reader follows: the reader applied a record that the
  // writer then rolled back (a failed tokened MANIFEST write), or the writer
  // was restored from an older copy. The reader must be reopened.
  if (is_full_state && applied_token_.has_value() &&
      token->ordinal < applied_token_->ordinal) {
    return Status::Corruption(
        "Tail reader: the full state of a new writer MANIFEST has a fence "
        "token below the applied one");
  }
  if (is_full_state) {
    // The full state of a new writer MANIFEST is the writer's current state
    // plus its newest token. Flushes without a token can have added data
    // after that token, which the reader also holds in its memtables, so a
    // Merge would apply twice. Apply it at once only when it restates the
    // applied state (FullStateRestatesAppliedState()). Otherwise it waits like
    // a flush without a token and applies with the run up to the next tokened
    // unit. That install is marked as an ingestion (install_marks_ingestion_),
    // like a bulk load, because the state can also hold a bulk load of an old
    // MANIFEST tail that the reader could not read.
    if (in_run) {
      full_state_seen_in_run_ = true;
      return Status::OK();
    }
    if (!FullStateRestatesAppliedState(unit, *token)) {
      TEST_SYNC_POINT("DBImplTailReader::CheckUnit:FullStateWaits");
      hold_waits_for_token_ = true;
      return Status::Incomplete(
          "Tail reader: the full state of a new writer MANIFEST can hold data "
          "after its token; it waits for the next token");
    }
  }
  // The full state of a new MANIFEST restates the newest token, so it may
  // repeat the last applied ordinal.
  if (applied_token_.has_value() &&
      (token->ordinal < applied_token_->ordinal ||
       (token->ordinal == applied_token_->ordinal && !is_full_state))) {
    return Status::Corruption(
        "Tail reader: writer fence tokens do not strictly grow");
  }
  // The reader position: the newest fence the reader has sealed.
  const uint64_t position = last_fence_ordinal_.has_value()
                                ? *last_fence_ordinal_
                                : installed_token_->ordinal;
  if (token->ordinal > position) {
    return Status::Incomplete("The writer is ahead of the tail reader");
  }
  // A full state at the installed ordinal restates the installed state, and the
  // install retires nothing (its group is already gone).
  if (is_full_state && token->ordinal == installed_token_->ordinal) {
    applied_token_ = token;
    return Status::OK();
  }
  // A bulk load adds data that no reader memtable has. It applies only at a
  // fence that the reader sealed with wait_for_install, because that seal stops
  // reader writes until the install. Otherwise a record after the bulk load,
  // such as a merge on a bulk key, would be read without the bulk data. The
  // full state of a new MANIFEST restates every file, also files that were
  // ingested long ago, so the bulk rule does not apply to it. A full state
  // reaches this check when it restates a token that an earlier pass applied
  // but did not install, because that pass was incomplete (for example, a table
  // failed to open, or a MANIFEST read error was reported). This check comes
  // after the position check, so that a writer ahead of the reader is not
  // reported as misuse.
  if (adds_ingested_files && !is_full_state &&
      bulk_fence_ordinals_.count(token->ordinal) == 0) {
    return Status::NotSupported(
        "Tail reader: the writer ingested files (bulk load) at a fence that "
        "the reader did not seal with SealAtFenceOptions::wait_for_install");
  }
  // The token must match a reader fence group exactly. This fails when the
  // application skipped a seal that the writer made (see
  // DB::OpenAsTailReader()), and the hold lasts until a reopen. Retiring
  // through a nearby group instead would apply the records between the two
  // groups twice, once from the memtables and once from the SST files.
  bool has_group = false;
  for (const FenceGroup& group : fence_groups_) {
    has_group = has_group || group.ordinal == token->ordinal;
  }
  if (!has_group) {
    return Status::Corruption(
        "Tail reader: no reader fence group matches a writer fence token");
  }
  applied_token_ = token;
  install_marks_ingestion_ = install_marks_ingestion_ || adds_ingested_files ||
                             is_full_state || checking_run_end_with_full_state_;
  return Status::OK();
}

bool DBImplTailReader::FullStateRestatesAppliedState(
    const std::vector<VersionEdit>& unit, const FenceToken& token) const {
  mutex_.AssertHeld();
  // Same token as the last applied tokened unit.
  if (!applied_token_.has_value() || token.ordinal != applied_token_->ordinal) {
    return false;
  }
  // Same last sequence number: every file that a flush without a token adds
  // raises it (VersionSet::latest_fence_token_last_sequence()).
  const std::optional<SequenceNumber>& token_last_sequence =
      versions_->latest_fence_token_last_sequence();
  SequenceNumber last_sequence = 0;
  for (const VersionEdit& e : unit) {
    if (e.HasLastSequence()) {
      last_sequence = std::max(last_sequence, e.GetLastSequence());
    }
  }
  if (!token_last_sequence.has_value() ||
      last_sequence != *token_last_sequence) {
    return false;
  }
  // Hardening that does not depend on the sequence number rule: every file
  // that the full state names must be in the installed Version of its column
  // family.
  for (const VersionEdit& e : unit) {
    if (e.GetNewFiles().empty()) {
      continue;
    }
    ColumnFamilyData* cfd =
        versions_->GetColumnFamilySet()->GetColumnFamily(e.GetColumnFamily());
    if (cfd == nullptr) {
      return false;
    }
    UnorderedSet<uint64_t> known;
    const VersionStorageInfo* vstorage = cfd->current()->storage_info();
    for (int level = 0; level < vstorage->num_levels(); ++level) {
      for (const FileMetaData* f : vstorage->LevelFiles(level)) {
        known.insert(f->fd.GetNumber());
      }
    }
    for (const auto& [level, f] : e.GetNewFiles()) {
      if (known.count(f.fd.GetNumber()) == 0) {
        return false;
      }
    }
  }
  return true;
}

Status DBImplTailReader::InstallAndRetire(
    const std::unordered_set<ColumnFamilyData*>& cfds_changed,
    JobContext* job_context) {
  mutex_.AssertHeld();
  Status s;
  const bool advanced = applied_token_.has_value() &&
                        applied_token_->ordinal > installed_token_->ordinal;
  // One SuperVersion per column family for this step: a column family can
  // both drop memtables and get a new Version.
  autovector<ColumnFamilyData*> cfds_to_install;
  // An install with ingested files, or of a full state that moves the reader
  // forward, is an ingestion-marked install (see install_marks_ingestion_ and
  // "Reads during a bulk install" in db_impl_tail_reader.h). The changed column
  // families of this pass hold every column family of the bulk unit: the
  // catch-up keeps them across incomplete passes and returns them from the pass
  // that appends its Versions, also when the read then fails.
  const bool marks_ingestion = advanced && install_marks_ingestion_;
  if (advanced) {
    // The new Versions are already current, so the SuperVersions built below
    // combine them with the remaining memtables.
    s = RetireFenceGroupsThrough(applied_token_->ordinal, job_context,
                                 &cfds_to_install);
    // The new Versions are already current, so a failed retire would leave
    // the records of the retired fences both in memtables and in SST files.
    // It cannot fail here: the gate checked that the reader group exists, and
    // a reader never flushes, so no memtable is being flushed (Busy).
    assert(s.ok());
    if (!s.ok()) {
      return s;
    }
  }
  for (ColumnFamilyData* cfd : cfds_changed) {
    if (!cfd->IsDropped() &&
        std::find(cfds_to_install.begin(), cfds_to_install.end(), cfd) ==
            cfds_to_install.end()) {
      cfds_to_install.push_back(cfd);
    }
  }
  for (ColumnFamilyData* cfd : cfds_to_install) {
    job_context->superversion_contexts.emplace_back(true);
    PrepareTailSuperVersion(cfd, &job_context->superversion_contexts.back());
  }
  job_context->superversion_contexts.emplace_back(false);
  PublishTailSuperVersions(&job_context->superversion_contexts.back(),
                           marks_ingestion ? &cfds_changed : nullptr);
  if (advanced || !cfds_changed.empty()) {
    PublishSecondaryReadView();
  }
  if (advanced) {
    installed_token_ = applied_token_;
    install_marks_ingestion_ = false;
    // The bulk write stop of these fences ends. The next UpdateWriteStop()
    // releases the writes.
    bulk_fence_ordinals_.erase(
        bulk_fence_ordinals_.begin(),
        bulk_fence_ordinals_.upper_bound(installed_token_->ordinal));
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Tail reader installed writer fence %" PRIu64,
                   installed_token_->ordinal);
  }
  return s;
}

void DBImplTailReader::LogCatchUpStats() const {
  uint64_t passes = 0;
  uint64_t mutex_micros = 0;
  uint64_t max_mutex_micros = 0;
  GetCatchUpStats(&passes, &mutex_micros, &max_mutex_micros);
  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Tail reader catch-up: %" PRIu64
                 " passes, DB mutex held %" PRIu64
                 " us in total, at most %" PRIu64 " us in one pass",
                 passes, mutex_micros, max_mutex_micros);
}

Status DBImplTailReader::CatchUp() {
  // One pass (see the class comment for the terms), in this order:
  // 1. Under the DB mutex, read the new writer MANIFEST units and apply them
  //    through the gate (ReadAndApply()). Then refresh the pending outputs
  //    (RefreshPendingOutputs()) and protect every file that the catch-up
  //    still needs (RebuildProtectedTableFiles()).
  // 2. If the pass is complete, install the Versions, retire the reader
  //    fence groups and publish, in the same DB mutex hold.
  // 3. Pick the status of the pass. An error from ReadAndApply() or
  //    InstallAndRetire() comes first, then a permanent gate hold, then
  //    TryAgain for an incomplete pass.
  // 4. Delete the intermediate links that no live Version and no protected
  //    set uses.
  // 5. Without the DB mutex, clean up the deferred SuperVersions that are
  //    queued at this point, so that their memtables are freed. A
  //    SuperVersion that a read queues later waits for the reclaimer thread
  //    or the next pass.
  // 6. Under the DB mutex, update the write stop and find obsolete files.
  //    Then purge them without the mutex.
  //
  // The catch-up cleans up deferred SuperVersions (step 5) and may hold the
  // DB mutex, so its own releases are cleaned up inline.
  InlineSuperVersionCleanupScope inline_cleanup;
  std::unordered_set<ColumnFamilyData*> cfds_changed;
  JobContext job_context(0);
  Status s;
  {
    InstrumentedMutexLock l(&mutex_);
    if (!open_finished_) {
      return s;
    }
    // Runs at the end of this block, while the mutex is still held.
    const uint64_t locked_at = immutable_db_options_.clock->NowMicros();
    Defer record_hold([this, locked_at]() {
      const uint64_t held =
          immutable_db_options_.clock->NowMicros() - locked_at;
      RecordTimeToHistogram(stats_, TAIL_READER_CATCH_UP_MUTEX_MICROS, held);
      catch_up_passes_.fetch_add(1, std::memory_order_relaxed);
      catch_up_mutex_micros_.fetch_add(held, std::memory_order_relaxed);
      if (held > catch_up_max_mutex_micros_.load(std::memory_order_relaxed)) {
        catch_up_max_mutex_micros_.store(held, std::memory_order_relaxed);
      }
    });
    TEST_SYNC_POINT("DBImplTailReader::CatchUp:Begin");
    std::vector<std::string> files_to_delete;
    // An early return of ReadAndApply() (for example, a failed switch, the DB
    // ID check, or a failed reopen after a read error) does not set it; such a
    // pass appended nothing and must not retire.
    bool incomplete = true;
    auto* reactive =
        static_cast_with_check<ReactiveVersionSet>(versions_.get());
    last_gate_status_.reset();
    s = reactive->ReadAndApply(&mutex_, &manifest_reader_,
                               manifest_reader_status_.get(), &cfds_changed,
                               &files_to_delete, this, &incomplete);
    RefreshPendingOutputs();
    // On every exit of the pass, protect every table file of the newest
    // catch-up state, installed or not, and the new files of the held units
    // (linked by OnUnitRead()). A failed pass can drop the Versions that use
    // the files that are not installed yet.
    reactive->RebuildProtectedTableFiles();
    // A pass that appended Versions installs and retires them in this same
    // DB mutex hold, also when the read then reported an error. Otherwise a
    // seal could install Version(T) with the memtables of T still in it.
    if (!incomplete) {
      s.UpdateIfOk(InstallAndRetire(cfds_changed, &job_context));
    }
    // A permanent gate hold (any status other than Incomplete) is the error of
    // this pass, also when the pass installed nothing. Incomplete can end
    // without a reopen: the writer is ahead, or a flush without a token waits
    // for its token. A held full state of a new writer MANIFEST makes every
    // pass incomplete, so this check comes before the TryAgain below.
    if (last_gate_status_.has_value() && !last_gate_status_->IsIncomplete() &&
        s.ok()) {
      s = *last_gate_status_;
    } else if (incomplete && s.ok()) {
      // A file that the newest state needs is gone, or failed to open, or
      // the full state of a new writer MANIFEST is not applied yet. A later
      // edit that deletes the file, or the first writer token after the switch
      // once the reader seals its fence, heals this.
      s = Status::TryAgain(
          "Tail reader: the writer state is not complete yet (a missing file "
          "or one that failed to open, or a new MANIFEST); holding");
    }
    last_gate_status_.reset();
    // files_to_delete holds the links of files that a builder found and a later
    // applied edit deleted (VersionBuilder's intermediate files). The builder
    // assumes that no installed Version uses such a file. The tail reader keeps
    // its builders across passes that install nothing (incomplete passes), so
    // the installed Version can still use such a file: for example, an
    // open-time file that a trivial move re-added and a writer compaction then
    // deleted, before the next install. Keep the link of every file that a live
    // Version uses or that the catch-up still needs; the obsolete-file purge
    // deletes it once neither holds.
    UnorderedSet<uint64_t> keep_files;
    if (!files_to_delete.empty()) {
      std::vector<uint64_t> live_tables;
      std::vector<uint64_t> live_blobs;
      versions_->AddLiveFiles(&live_tables, &live_blobs);
      keep_files.insert(live_tables.begin(), live_tables.end());
      const UnorderedSet<uint64_t>& pending =
          versions_->protected_table_files();
      keep_files.insert(pending.begin(), pending.end());
    }
    for (const auto& file : files_to_delete) {
      uint64_t number = 0;
      FileType type;
      const size_t slash = file.find_last_of('/');
      if (ParseFileName(
              slash == std::string::npos ? file : file.substr(slash + 1),
              &number, &type) &&
          keep_files.count(number) > 0) {
        continue;
      }
      IOStatus io_s = fs_->DeleteFile(file, IOOptions(), nullptr);
      if (!io_s.ok()) {
        ROCKS_LOG_INFO(immutable_db_options_.info_log,
                       "Cannot delete file %s: %s", file.c_str(),
                       io_s.ToString().c_str());
      }
    }
  }
  CleanupRetiredSecondaryReadViews();
  job_context.Clean();
  JobContext purge_job_context(0);
  {
    InstrumentedMutexLock l(&mutex_);
    UpdateWriteStop();
    // A full scan keeps the protected links (see OnUnitRead()).
    FindObsoleteFiles(&purge_job_context, /*force=*/false);
  }
  if (purge_job_context.HaveSomethingToDelete()) {
    PurgeObsoleteFiles(purge_job_context);
  }
  purge_job_context.Clean();
  TEST_SYNC_POINT_CALLBACK("DBImplTailReader::CatchUp:End", &s);
  return s;
}

Status DBImplTailReader::SwitchMemtableForSeal(ColumnFamilyData* cfd,
                                               WriteContext* write_context,
                                               bool finish_now) {
  mutex_.AssertHeld();
  Status s;
  TEST_SYNC_POINT_CALLBACK("DBImplTailReader::SwitchMemtableForSeal:Begin", &s);
  if (!s.ok()) {
    return s;
  }
  // The new memtable must start at LastSequence(): the lock-free tries of a
  // multi column family read (DBImpl::MultiCFSnapshot()) retry when the
  // earliest sequence number of a referenced mutable memtable is above the
  // read's sequence number, which is how they notice a seal that came after
  // they loaded it.
  MemTable* new_mem = cfd->ConstructNewMemtable(
      cfd->GetLatestMutableCFOptions(), versions_->LastSequence());
  // As the primary seal does: moves its memory out of the write buffer
  // manager's mutable count, and makes the memtable read-only.
  cfd->mem()->MarkImmutable();
  cfd->mem()->ConstructFragmentedRangeTombstones();
  cfd->imm()->Add(cfd->mem(), &write_context->memtables_to_free_);
  new_mem->Ref();
  // SetMemtable() gives the new memtable the next memtable ID, which fence
  // groups rely on.
  cfd->SetMemtable(new_mem);
  write_context->superversion_context.NewSuperVersion();
  // The caller publishes the SuperVersions of all switched column families
  // in one window (PublishTailSuperVersions()).
  PrepareTailSuperVersion(cfd, &write_context->superversion_context);
  // UpdateWriteStop() walks every column family, so a seal of several column
  // families runs it once, in FinishSealSwitches(), instead of once per column
  // family. With finish_now = true, this skips the write buffer manager
  // refresh that FinishSealSwitches() also runs. That refresh would do nothing
  // here: a tail reader opens the DB read-only, so it has no write buffer
  // manager flush initiator.
  if (finish_now) {
    UpdateWriteStop();
  }
  return Status::OK();
}

void DBImplTailReader::FinishSealSwitches() {
  DBImpl::FinishSealSwitches();
  UpdateWriteStop();
}

void DBImplTailReader::UpdateWriteStop() {
  mutex_.AssertHeld();
  const uint64_t budget =
      immutable_db_options_.tail_reader_memtable_budget_bytes;
  const int cap = immutable_db_options_.tail_reader_max_immutable_memtables;
  bool cap_reached = false;
  uint64_t usage = 0;
  for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
    if (cfd->IsDropped() || !cfd->initialized()) {
      continue;
    }
    cap_reached = cap_reached || cfd->imm()->NumNotFlushed() >= cap;
    // The memtable lists count a memtable until its last reference goes (O(1)
    // per column family), so a retired memtable that a read still uses stays
    // counted. A write buffer manager is not used: it can be shared with other
    // DBs. The usage is also summed without a budget, for the log below.
    usage += cfd->imm()->ApproximateMemoryUsage() +
             cfd->mem()->ApproximateMemoryUsageFast();
  }
  const bool budget_reached = budget > 0 && usage >= budget;
  const bool stop = cap_reached || budget_reached;
  // Only a bulk fence that the reader has sealed stops writes (the bulk write
  // stop). A bulk seal records its fence before the seal, so a stop taken in
  // between would make the seal wait behind a stopped write.
  const bool bulk_stop = !bulk_fence_ordinals_.empty() &&
                         last_fence_ordinal_.has_value() &&
                         *bulk_fence_ordinals_.begin() <= *last_fence_ordinal_;
  if (bulk_stop && tail_reader_write_stop_token_ == nullptr) {
    ROCKS_LOG_WARN(immutable_db_options_.info_log,
                   "Tail reader writes stop until the writer state of bulk "
                   "load fence %" PRIu64 " is installed",
                   *bulk_fence_ordinals_.rbegin());
    tail_reader_write_stop_token_ = write_controller_.GetStopToken();
  } else if (stop && tail_reader_write_stop_token_ == nullptr) {
    ROCKS_LOG_WARN(
        immutable_db_options_.info_log,
        "Tail reader writes stop:%s%s (memtables use %" PRIu64
        " bytes, budget %" PRIu64
        ", cap %d immutable memtables per column family)",
        budget_reached ? " the memtable budget is reached" : "",
        cap_reached ? (budget_reached ? " and a column family reached the cap"
                                      : " a column family reached the cap")
                    : "",
        usage, budget, cap);
    tail_reader_write_stop_token_ = write_controller_.GetStopToken();
  } else if (!stop && !bulk_stop && tail_reader_write_stop_token_ != nullptr) {
    tail_reader_write_stop_token_.reset();
    bg_cv_.SignalAll();
  }
}

Status DBImplTailReader::ValidateOptions(
    const DBOptions& db_options,
    const std::vector<ColumnFamilyDescriptor>& column_families) {
  // The checks of a normal open first.
  Status s = DBImpl::ValidateOptions(db_options, column_families);
  if (!s.ok()) {
    return s;
  }
  if (db_options.fence_mode) {
    return Status::InvalidArgument(
        "fence_mode is for the writer, not for a tail reader");
  }
  // A tail reader has no WAL.
  if (db_options.manual_wal_flush) {
    return Status::InvalidArgument(
        "A tail reader does not support manual_wal_flush");
  }
  // unordered_write and enable_pipelined_write take other write paths
  // (WriteImplWALOnly(), PipelinedWriteImpl()) that call PreprocessWrite().
  // That function needs a WAL, switches memtables without the reader's write
  // stop, and marks the data as unpersisted, so Close() would flush.
  // two_write_queues is rejected because the reader write path is not
  // verified with the second write queue. Supporting it is a possible
  // follow-up.
  if (db_options.unordered_write || db_options.two_write_queues ||
      db_options.enable_pipelined_write) {
    return Status::InvalidArgument(
        "A tail reader does not support unordered_write, two_write_queues and "
        "enable_pipelined_write");
  }
  if (db_options.reader_seqno_base == 0 ||
      db_options.reader_seqno_base >= kMaxSequenceNumber) {
    return Status::InvalidArgument("reader_seqno_base is out of range");
  }
  if (db_options.tail_reader_max_immutable_memtables < 1) {
    return Status::InvalidArgument(
        "tail_reader_max_immutable_memtables must be at least 1");
  }
  for (const auto& cf : column_families) {
    const ColumnFamilyOptions& o = cf.options;
    // Blob direct write writes blob files on the write path.
    if (o.enable_blob_direct_write) {
      return Status::NotSupported(
          "A tail reader does not support enable_blob_direct_write");
    }
    if (o.comparator != nullptr && o.comparator->timestamp_size() > 0) {
      return Status::NotSupported(
          "A tail reader does not support user-defined timestamps");
    }
    // An in-place update keeps the old sequence number, so a read at a
    // sequence number could see a later value.
    if (o.inplace_update_support) {
      return Status::NotSupported(
          "A tail reader does not support inplace_update_support");
    }
    // The merge in the write path reads the DB outside the reader's rules.
    if (o.max_successive_merges > 0) {
      return Status::NotSupported(
          "A tail reader does not support max_successive_merges > 0");
    }
  }
  return Status::OK();
}

ColumnFamilyOptions DBImplTailReader::SanitizeCfOptions(
    const DBOptions& db_options, ColumnFamilyOptions cf_options) {
  // The writer's L0 files and compaction debt are in the reader's Versions,
  // but the reader cannot compact, so they must not stop reader writes:
  // disable_auto_compactions turns those stops off, and the trigger and limit
  // values below keep them off too. A soft limit of 0 also makes every column
  // family hold a compaction pressure token, so WriteImpl() ignores low_pri.
  cf_options.level0_slowdown_writes_trigger = INT_MAX;
  cf_options.level0_stop_writes_trigger = INT_MAX;
  cf_options.soft_pending_compaction_bytes_limit = 0;
  cf_options.hard_pending_compaction_bytes_limit = 0;
  cf_options.disable_auto_compactions = true;
  // One seal per fence would reach a small max_write_buffer_number with little
  // memory used, so the reader cap replaces it: UpdateWriteStop() stops writes
  // at exactly the cap. The base limit is set above the cap, so that it never
  // slows down or stops writes first. No seal takes a column family past the
  // cap, so a column family holds at most cap + 1 unflushed memtables (cap
  // immutable ones and the mutable one). The base limit slows writes at
  // max_write_buffer_number - 1 unflushed memtables, so any value of at least
  // cap + 3 is correct. The value is 2 * cap + 2 instead of cap + 3 only for
  // margin; it is at least cap + 3 for every cap of 1 or more. A large value
  // costs nothing here, because max_write_buffer_size_to_maintain is 0 below.
  //
  // The limit is computed in 64 bits and capped, so that a huge cap (for
  // example INT_MAX for "no cap") does not overflow.
  cf_options.max_write_buffer_number = static_cast<int>(std::min<int64_t>(
      2 * int64_t{db_options.tail_reader_max_immutable_memtables} + 2,
      std::numeric_limits<int>::max()));
  cf_options.max_write_buffer_size_to_maintain = 0;
  return cf_options;
}

Status DBImplTailReader::FinishOpen() {
  mutex_.AssertHeld();
  TEST_SYNC_POINT("DBImplTailReader::FinishOpen:Begin");
  // Without a token, the writer's state matches no stream position.
  if (!versions_->latest_fence_token().has_value()) {
    return Status::TryAgain("The writer has not published a fence token yet");
  }
  // A missing file makes the recovery keep an older state of a column family,
  // which would not match the token. This check finds files that are gone.
  // With the default verify_sst_unique_id_in_manifest = true, it also finds
  // files that fail to open. With that option false, a table file with the
  // right size that fails to open is not found (see DB::OpenAsTailReader()).
  if (SecondaryHasMissingFiles()) {
    return Status::TryAgain(
        "A file of the writer's state at its newest token is missing; retry "
        "the open");
  }
  // The writer can persist data after its newest fence without a token (see
  // DBOptions::fence_mode), but the reader starts at the fence of that token.
  // So the state must hold nothing after it: its last sequence number must not
  // be above that of the newest tokened edit. When the writer starts a new
  // MANIFEST (also at a writer reopen), the file begins with a copy of the
  // whole state (the full state, see include/rocksdb/fence.h), which repeats
  // the newest token and can include later data. While the newest token is only
  // in that full state, recovery leaves latest_fence_token_last_sequence()
  // empty (see its comment in version_set.h), and the open waits for the next
  // token.
  const std::optional<SequenceNumber>& token_last_sequence =
      versions_->latest_fence_token_last_sequence();
  if (!token_last_sequence.has_value() ||
      versions_->LastSequence() > *token_last_sequence) {
    return Status::TryAgain(
        "The writer has data after its newest fence token; retry the open "
        "after the next seal");
  }
  // Reader sequence numbers start at reader_seqno_base, above every writer
  // sequence number.
  const SequenceNumber base = immutable_db_options_.reader_seqno_base;
  // Every writer file is below it too: VersionEdit::AddFile() raises an edit's
  // last sequence number to its file's largest one, and recovery sets
  // LastSequence() to the largest value of the records it applied. The gate
  // checks held records against reader_seqno_base before they apply
  // (CheckUnit()).
  if (versions_->LastSequence() >= base) {
    return Status::InvalidArgument(
        "The writer's last sequence number reaches reader_seqno_base");
  }
  versions_->SetLastAllocatedSequence(base - 1);
  versions_->SetLastPublishedSequence(base - 1);
  versions_->SetLastSequence(base - 1);
  // The open ends at the writer's newest token, with no reader write after
  // it, so it is a fence step: the next fence can be a bulk seal.
  newest_fence_step_sequence_ = base - 1;
  installed_token_ = versions_->latest_fence_token();
  applied_token_ = installed_token_;
  // Holds of the open-time recovery are not errors of a catch-up pass. A hold
  // other than Incomplete comes only from a damaged MANIFEST; it is logged here
  // and shows again at the first catch-up pass.
  if (last_gate_status_.has_value() && !last_gate_status_->IsIncomplete()) {
    ROCKS_LOG_WARN(immutable_db_options_.info_log,
                   "Tail reader open: the writer MANIFEST holds a unit that "
                   "the reader cannot apply (%s); the first catch-up pass "
                   "reports it again",
                   last_gate_status_->ToString().c_str());
  }
  last_gate_status_.reset();
  hold_waits_for_token_ = false;
  // From here on, reads take tail_pub_mu_ instead of the DB mutex, and the
  // reclaimer thread cleans up the SuperVersions whose last reference a read
  // drops (see DBImpl::tail_pub_mu_). The open installs the first
  // SuperVersions after this point.
  for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
    cfd->SetTailPublishMutex(&tail_pub_mu_);
  }
  EnableSuperVersionCleanupDeferral();
  open_finished_ = true;
  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Tail reader opened at fence %" PRIu64
                 "; reader sequence numbers start at %" PRIu64,
                 versions_->latest_fence_token()->ordinal, base);
  return Status::OK();
}

namespace {
// Returns the contents of the writer's CURRENT file, which names its MANIFEST,
// or an empty string if the file cannot be read.
std::string ReadWriterCurrent(const DBOptions& db_options,
                              const std::string& writer_path) {
  std::string current;
  if (!ReadFileToString(db_options.env, CurrentFileName(writer_path), &current)
           .ok()) {
    current.clear();
  }
  return current;
}

// A writer that starts a new MANIFEST deletes the old one. An open that read
// CURRENT just before can then miss the MANIFEST file that CURRENT named.
// Report that as TryAgain only when CURRENT now names another MANIFEST than
// it did before the open (`current_before`). Any other PathNotFound, such as
// a missing parent of the reader directory or a CURRENT that names a lost
// MANIFEST, keeps its error.
Status MapManifestRollToTryAgain(const DBOptions& db_options,
                                 const std::string& writer_path,
                                 const std::string& current_before, Status s) {
  if (s.IsPathNotFound() && !current_before.empty()) {
    const std::string current_now = ReadWriterCurrent(db_options, writer_path);
    if (!current_now.empty() && current_now != current_before) {
      return Status::TryAgain(
          "The writer started a new MANIFEST during the open; retry the open");
    }
  }
  return s;
}
}  // namespace

Status DB::OpenAsTailReader(
    const DBOptions& db_options, const std::string& name,
    const std::string& writer_path,
    const std::vector<ColumnFamilyDescriptor>& column_families,
    std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr) {
  dbptr->reset();
  Status s = DBImplTailReader::ValidateOptions(db_options, column_families);
  if (!s.ok()) {
    return s;
  }
  const std::string current_before = ReadWriterCurrent(db_options, writer_path);
  // The reader seals and stops on every column family of the writer. A
  // follower recovers only the column families that it opens, so compare
  // with the writer's MANIFEST.
  std::vector<std::string> writer_cf_names;
  s = DB::ListColumnFamilies(db_options, writer_path, &writer_cf_names);
  if (!s.ok()) {
    return MapManifestRollToTryAgain(db_options, writer_path, current_before,
                                     s);
  }
  UnorderedSet<std::string> requested;
  for (const auto& cf : column_families) {
    requested.insert(cf.name);
  }
  if (requested.size() != column_families.size() ||
      requested != UnorderedSet<std::string>(writer_cf_names.begin(),
                                             writer_cf_names.end())) {
    return Status::InvalidArgument(
        "A tail reader must open exactly the column families of the writer");
  }
  TEST_SYNC_POINT("DB::OpenAsTailReader:AfterFirstListing");
  std::vector<ColumnFamilyDescriptor> reader_column_families;
  reader_column_families.reserve(column_families.size());
  for (const auto& cf : column_families) {
    reader_column_families.emplace_back(
        cf.name, DBImplTailReader::SanitizeCfOptions(db_options, cf.options));
  }
  s = DBImplFollower::OpenImpl(db_options, name, writer_path,
                               reader_column_families, handles, dbptr,
                               true /* tail_reader */);
  if (!s.ok()) {
    return MapManifestRollToTryAgain(db_options, writer_path, current_before,
                                     s);
  }
  // The writer can add a column family until its first fence. Once the open
  // found a token, the set is final, so compare it again.
  std::vector<std::string> names_after_open;
  s = DB::ListColumnFamilies(db_options, writer_path, &names_after_open);
  if (s.ok() &&
      requested != UnorderedSet<std::string>(names_after_open.begin(),
                                             names_after_open.end())) {
    s = Status::TryAgain("The writer's column families changed during open");
  }
  s = MapManifestRollToTryAgain(db_options, writer_path, current_before, s);
  if (!s.ok()) {
    for (ColumnFamilyHandle* h : *handles) {
      delete h;
    }
    handles->clear();
    dbptr->reset();
  }
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
