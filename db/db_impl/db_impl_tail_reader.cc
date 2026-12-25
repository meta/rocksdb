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

#include "file/filename.h"
#include "logging/logging.h"
#include "rocksdb/comparator.h"
#include "util/hash_containers.h"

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
  if (options.wait_for_install) {
    return Status::NotSupported(
        "SealAtFenceOptions::wait_for_install is not supported in tail "
        "reader mode");
  }
  return SealAtFenceImpl(token.ordinal, token.payload);
}

Status DBImplTailReader::SwitchMemtableForSeal(ColumnFamilyData* cfd,
                                               WriteContext* write_context,
                                               bool finish_now) {
  mutex_.AssertHeld();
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
  cfd->InstallSuperVersion(&write_context->superversion_context, &mutex_);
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
    // O(1) per column family.
    usage += cfd->imm()->ApproximateMemoryUsage() +
             cfd->mem()->ApproximateMemoryUsageFast();
  }
  const bool budget_reached = budget > 0 && usage >= budget;
  const bool stop = cap_reached || budget_reached;
  if (stop && tail_reader_write_stop_token_ == nullptr) {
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
  } else if (!stop && tail_reader_write_stop_token_ != nullptr) {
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
        "A file of the writer's newest state is missing; retry the open");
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
  // LastSequence() to the largest value it read.
  if (versions_->LastSequence() >= base) {
    return Status::InvalidArgument(
        "The writer's last sequence number reaches reader_seqno_base");
  }
  versions_->SetLastAllocatedSequence(base - 1);
  versions_->SetLastPublishedSequence(base - 1);
  versions_->SetLastSequence(base - 1);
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
