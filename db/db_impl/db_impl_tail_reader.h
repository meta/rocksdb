//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "db/db_impl/db_impl_follower.h"
#include "db/snapshot_impl.h"
#include "db/version_edit_handler.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {

// A tail reader (DB::OpenAsTailReader()): a follower of a fence-mode writer
// (see DBOptions::fence_mode) that the application also writes to.
//
// Background: the application applies one input stream to two DBs. The
// writer flushes it to SST files. The reader keeps it only in memtables and
// serves reads from its memtables together with the writer's SST files,
// which it reads from the writer's MANIFEST at open and in each catch-up pass,
// through hard links.
//
// What this class adds to the follower:
// - Writes. A write goes through DBImpl::WriteImpl() with the WAL forced off
//   (tail_reader_mode_). Sequence numbers start at reader_seqno_base, above
//   every writer sequence number, so a reader record wins over the writer's
//   copy of an older record.
// - Seals. A full memtable, and SealAtFence(), make the mutable memtable
//   immutable without a WAL, a MANIFEST write or a flush
//   (SwitchMemtableForSeal()). The reader never flushes, and its close drops
//   its memtables.
// - Write stops. A write waits like a normal write stop while the memtables
//   use tail_reader_memtable_budget_bytes or more, or while a column family
//   has tail_reader_max_immutable_memtables immutable memtables (the open sets
//   max_write_buffer_number from it), and from a bulk seal until its install
//   (the bulk write stop, see "Bulk loads" below). See "Write stops" in
//   DB::OpenAsTailReader() for the full rule.
// - Catch-up (CatchUp(), on the follower's refresh thread). Each pass reads
//   the new writer MANIFEST records and installs the writer state up to the
//   reader position. The terms and an example follow below.
// - Bulk loads. A writer ingestion with a fence token is a bulk load at fence
//   F_b (see "Bulk load" at DB::OpenAsTailReader(), include/rocksdb/db.h). No
//   reader memtable has its data. The reader installs it only after it seals
//   F_b with SealAtFenceOptions::wait_for_install (the bulk seal). One bulk
//   fence F_b goes through these steps:
//   1. SealAtFence() checks that the reader wrote nothing since its newest
//      fence step (newest_fence_step_sequence_), and that F_b is larger than
//      the newest fence. It adds F_b to bulk_fence_ordinals_, then seals F_b.
//      A failed seal removes F_b again.
//   2. UpdateWriteStop() takes the bulk write stop while bulk_fence_ordinals_
//      has a fence at or below the reader position (last_fence_ordinal_). F_b
//      is added before the seal moves the position to it, so a catch-up pass
//      that runs in between takes no stop.
//   3. CheckUnitImpl() applies a writer unit with ingested files only at a
//      fence in bulk_fence_ordinals_, and only after the position check. It
//      then sets install_marks_ingestion_.
//   4. InstallAndRetire() marks the install as an ingestion in its publish
//      window (see "Reads during a bulk install" below), then erases every
//      bulk fence at or below the installed fence.
//   5. The UpdateWriteStop() after the catch-up pass ends the bulk write stop,
//      unless the memtable budget or the immutable memtable cap still holds
//      the write stop.
// - Reads during a bulk install. A bulk install adds SST data but no new
//   reader sequence number, so a read cannot use its sequence number to tell
//   whether it has the bulk data. Each read path is safe for its own reason:
//   - Get() and NewIterator() read the sequence number before the
//     SuperVersion. Writes stop from the bulk seal until the install, so a
//     write that such a read can see was released after the install, and the
//     SuperVersion that the read takes after it has the bulk files.
//   - NewIterators() references every column family and reads the sequence
//     number under tail_pub_mu_, so a publish window is atomic for it.
//   - A MultiGet of several column families first tries without tail_pub_mu_
//     (DBImpl::MultiCFSnapshot()). That try loads ingestion_state_counter_
//     before and after its references and retries when the value changed.
//     The install makes the counter odd, then even again, inside its publish
//     window, so a try under tail_pub_mu_ never sees it odd.
//   - A MultiGet of one column family and Iterator::Refresh() compare the
//     SuperVersion with the last ingestion Version of the column family
//     (DBImpl::SuperVersionMissesIngestion()). The install records that
//     Version in its publish window. On a miss, the read takes a new reference
//     under tail_pub_mu_ (DBImpl::ReplaceSuperVersionMissingIngestion()).
//   - A write that sees the bulk write stop end runs an acquire fence
//     (DBImpl::PreprocessTailReaderWrite()), so a read at its sequence number
//     sees the stores of the publish window.
// - New writer MANIFEST. When the writer starts a new MANIFEST, the catch-up
//   switches to it once the old one is read to its end (or its tail is lost),
//   and applies the full state of the new MANIFEST as one gated unit. See
//   "New writer MANIFEST" at DB::OpenAsTailReader().
// - Catch-up statistics, for sizing. catch_up_passes_ counts the passes,
//   TAIL_READER_CATCH_UP_MUTEX_MICROS measures the first DB mutex hold of each
//   pass (seals and GetLatestFence() wait for it), and TAIL_READER_SEAL_MICROS
//   measures each SealAtFence() call.
// - Reads never take the DB mutex, which a catch-up pass holds during its I/O.
//   Seals and installs publish their SuperVersions under a second mutex
//   (DBImpl::tail_pub_mu_), and a read that drops the last reference to a
//   SuperVersion leaves its cleanup to a background thread
//   (DBImplSecondary::EnableSuperVersionCleanupDeferral()). Get(), MultiGet()
//   and NewIterator() of a secondary already read the current SuperVersion at
//   LastSequence(), so they see reader writes without a change. On a
//   secondary or follower, only NewIterators() uses the published read view
//   (DBImplSecondary::SecondaryReadView), which is published only at open and
//   at catch-up. So in reader mode, NewIterators() takes the current
//   SuperVersions (DBImplSecondary::NewIteratorsImpl()).
// - Snapshots. GetSnapshot() pins the current SuperVersion of every column
//   family and the reader sequence number, so reads at the snapshot see one
//   point of the stream across catch-ups (see GetSnapshot()).
//
// Catch-up terms. Fence, seal and fence group are defined in the overview
// above DBImpl::FenceGroup (db/db_impl/db_impl.h). The list below gives the
// terms of the catch-up, and "retire" in its reader sense.
// - Unit: one writer MANIFEST edit outside an atomic group, or one complete
//   atomic group (see ManifestUnitGate).
// - Pass: one CatchUp() call. It reads the new units and asks the gate
//   (CheckUnit()) about each one, in order.
// - Reader position: the newest fence that the reader has sealed
//   (last_fence_ordinal_). Before the first seal after the open, it is the
//   installed token. A unit with fence token T waits until T is at or below
//   the reader position, so the reader never shows writer data that its own
//   position has not reached.
// - Apply: add a unit to the catch-up Version builders. Reads do not see it
//   yet. The check of a tokened unit moves applied_token_.
// - Hold: keep a unit in memory, in order, instead of applying it. Every later
//   unit is held behind it. A hold with Status::Incomplete can end: the writer
//   is ahead of the reader position, or the unit waits for its token. Then the
//   unit applies later in the same pass, when a later unit ends its run, or in
//   a later pass. Any other status is a permanent hold. It lasts until a
//   reopen or until a MANIFEST switch drops it: a lost tail always drops it,
//   and a normal switch drops it when no held unit other than a full state
//   carries a token (HasHeldTokenedUnit()). A permanent hold is logged, the
//   reader serves its last installed state, and its writes stop once memory
//   fills.
// - Run: a writer flush without a token holds data after the newest fence,
//   so it waits for the next unit with a token. The run is every held unit
//   up to and including the first held unit with a token, so it can include
//   compactions that wait behind the flush. The units of a run apply in one
//   go, and only when every one of them passes the gate.
// - Install: at the end of a complete pass (see
//   VersionEditHandlerPointInTime::SetRequireAllColumnFamiliesComplete()),
//   the built Versions become current, and new SuperVersions show them.
//   installed_token_ moves to applied_token_.
// - Retire: in the same DB mutex hold as the install, drop the reader's
//   fence groups through installed_token_. Their records are now in the
//   writer's SST files.
//
// The open uses the same gate. It applies the writer's MANIFEST up to its
// newest token and holds the units after it for the first pass.
//
// Example (the fence numbers are an example). The reader installed fence 10
// and then sealed fence 20, so its position is 20. A pass reads four new
// writer units:
//
//   writer unit:  U1 flush    U2 compaction  U3 flush    U4 flush
//   its token:    none        none           20          30
//   gate answer:  hold, waits hold, behind   ends the    hold, writer
//                 for a token U1             run U1-U3   is ahead
//
// U1 to U3 apply together when U3 passes the gate, and applied_token_
// becomes 20. If the pass is complete, it installs the writer state at fence
// 20 and retires reader fence group 20. U4 stays held, because 30 is above
// the reader position. When the reader seals fence 30, the next pass applies
// U4 and installs at fence 30.
class DBImplTailReader : public DBImplFollower, private ManifestUnitGate {
 public:
  DBImplTailReader(const DBOptions& db_options, std::unique_ptr<Env>&& env,
                   const std::string& dbname, std::string src_path);
  // Stops the refresh thread before the members it uses are destroyed.
  ~DBImplTailReader() override {
    StopCatchUpThread();
    // An open that fails before the reader finishes opening (FinishOpen()) logs
    // nothing, so that an application that retries an open after TryAgain does
    // not write one line per attempt.
    if (open_finished_) {
      LogCatchUpStats();
    }
    ReleaseLeftoverSnapshots();
    // A failed open can end right after a gate hold, before anything reads
    // the gate status.
    if (last_gate_status_.has_value()) {
      last_gate_status_->PermitUncheckedError();
    }
  }

  // The follower rejects writes; a tail reader takes them. DBImpl's
  // functions build a WriteBatch and call Write().
  using DBImpl::Put;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& value) override {
    return DBImpl::Put(options, column_family, key, value);
  }
  using DBImpl::PutEntity;
  Status PutEntity(const WriteOptions& options,
                   ColumnFamilyHandle* column_family, const Slice& key,
                   const WideColumns& columns) override {
    return DBImpl::PutEntity(options, column_family, key, columns);
  }
  Status PutEntity(const WriteOptions& options, const Slice& key,
                   const AttributeGroups& attribute_groups) override {
    return DBImpl::PutEntity(options, key, attribute_groups);
  }
  using DBImpl::Merge;
  Status Merge(const WriteOptions& options, ColumnFamilyHandle* column_family,
               const Slice& key, const Slice& value) override {
    return DBImpl::Merge(options, column_family, key, value);
  }
  using DBImpl::Delete;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key) override {
    return DBImpl::Delete(options, column_family, key);
  }
  using DBImpl::SingleDelete;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family,
                      const Slice& key) override {
    return DBImpl::SingleDelete(options, column_family, key);
  }
  Status Write(const WriteOptions& options, WriteBatch* updates) override {
    return DBImpl::Write(options, updates);
  }

  // It switches memtables with the primary SwitchMemtable(), which a tail
  // reader does not use.
  Status IngestWriteBatchWithIndex(
      const WriteOptions& /*options*/,
      std::shared_ptr<WriteBatchWithIndex> /*wbwi*/) override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }

  // A tail reader never flushes: its memtables hold data that the writer
  // flushes.
  using DBImplSecondary::Flush;
  Status Flush(const FlushOptions& /*options*/,
               const std::vector<ColumnFamilyHandle*>& /*cfs*/) override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }
  Status WaitForCompact(
      const WaitForCompactOptions& wait_for_compact_options) override {
    if (wait_for_compact_options.flush) {
      return Status::NotSupported("Not supported in tail reader mode.");
    }
    return DBImplFollower::WaitForCompact(wait_for_compact_options);
  }

  // Seals at a fence like the writer, but never flushes. With wait_for_install
  // (a bulk seal), it returns InvalidArgument when the reader wrote a record
  // after its newest fence step (newest_fence_step_sequence_), and after the
  // seal, writes stop until the writer state of this fence is installed
  // (bulk_fence_ordinals_).
  Status SealAtFence(const SealAtFenceOptions& options,
                     const FenceToken& token) override;

  // The token of the writer state that the reader installed last. The
  // application resumes the stream at it after a reopen.
  Status GetLatestFence(FenceToken* token) override;

  // The catch-up runs only on the refresh thread, through the gate.
  Status TryCatchUpWithPrimary() override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }

  // A tail reader holds data that is only in its memtables, and its files are
  // links to the writer's: a checkpoint or backup of it would miss the
  // memtable data. Take checkpoints and backups on the writer. These calls
  // back Checkpoint and BackupEngine.
  Status GetLiveFiles(std::vector<std::string>& /*files*/,
                      uint64_t* /*manifest_file_size*/,
                      bool /*flush_memtable*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }
  Status GetLiveFilesStorageInfo(
      const LiveFilesStorageInfoOptions& /*opts*/,
      std::vector<LiveFileStorageInfo>* /*files*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }
  Status GetLiveFilesChecksumInfo(
      FileChecksumList* /*checksum_list*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }

  // A sequence number alone is not a point in time on a tail reader, because
  // every writer sequence number is below every reader sequence number and a
  // catch-up installs writer files. So a tail reader snapshot pins, in one hold
  // of tail_pub_mu_ (see DBImpl::tail_pub_mu_), the current SuperVersion of
  // every column family (the writer Version and the reader memtables) and the
  // reader sequence number. Reads and iterators that name it use the pinned
  // view. Until ReleaseSnapshot() and until the iterators and results created
  // with the snapshot are destroyed, the pinned memtables stay in memory and
  // count toward the budget, and the links to the files of the pinned Versions
  // stay. See DB::OpenAsTailReader() for the read calls that support it.
  const Snapshot* GetSnapshot() override;
  void ReleaseSnapshot(const Snapshot* snapshot) override;

  // Returns Aborted while a snapshot is unreleased, as DB::Close() documents,
  // before any state changes; the application releases the snapshots and
  // calls Close() again. The destructor releases the snapshots that are left.
  Status Close() override {
    {
      MutexLock l(&snapshots_mu_);
      if (!live_snapshots_.empty()) {
        return Status::Aborted("Cannot close DB with unreleased snapshot.");
      }
    }
    return DBImplFollower::Close();
  }

  // Runs one catch-up step now, as the refresh thread does.
  Status TEST_CatchUp() { return CatchUp(); }

  // See DBImplSecondary::EnableSuperVersionCleanupDeferral().
  using DBImplSecondary::TEST_PendingSuperVersionCleanups;
  using DBImplSecondary::TEST_WaitForSuperVersionCleanups;

  // Stops the refresh thread, so that only TEST_CatchUp() catches up.
  void TEST_StopCatchUpThread() { StopCatchUpThread(); }

  // See catch_up_passes_.
  void GetCatchUpStats(uint64_t* passes, uint64_t* mutex_micros,
                       uint64_t* max_mutex_micros) const {
    *passes = catch_up_passes_.load(std::memory_order_relaxed);
    *mutex_micros = catch_up_mutex_micros_.load(std::memory_order_relaxed);
    *max_mutex_micros =
        catch_up_max_mutex_micros_.load(std::memory_order_relaxed);
  }

  // Checks the options of DB::OpenAsTailReader(), before the open.
  static Status ValidateOptions(
      const DBOptions& db_options,
      const std::vector<ColumnFamilyDescriptor>& column_families);

  // Returns the column family options that a tail reader runs with: the write
  // stops on the writer's L0 files and compaction debt are off (the reader
  // cannot change them), max_write_buffer_number comes from
  // tail_reader_max_immutable_memtables, and no memtable history is kept.
  static ColumnFamilyOptions SanitizeCfOptions(const DBOptions& db_options,
                                               ColumnFamilyOptions cf_options);

  // Checks the recovered writer state and starts the reader sequence
  // numbers. See DB::OpenAsTailReader(). REQUIRES: mutex held.
  Status FinishOpen();

 protected:
  Status ResolveSnapshotForRead(const ReadOptions& read_options,
                                ColumnFamilyData* cfd, SuperVersion** pinned_sv,
                                SequenceNumber* snapshot_seq) override;
  Status SwitchMemtableForSeal(ColumnFamilyData* cfd,
                               WriteContext* write_context,
                               bool finish_now) override;
  void FinishSealSwitches() override;

  Status CatchUp() override;
  ManifestUnitGate* RecoveryUnitGate() override { return this; }

 private:
  // Takes the write stop when a column family has
  // tail_reader_max_immutable_memtables immutable memtables, when the
  // memtables use tail_reader_memtable_budget_bytes or more, or while a bulk
  // seal waits for its install (the bulk write stop, see
  // bulk_fence_ordinals_), and releases it otherwise. Runs at each seal and
  // after each catch-up pass. REQUIRES: mutex held.
  void UpdateWriteStop();

  // ManifestUnitGate. A writer flush without a fence token (it adds files
  // and deletes none) holds as a unit that waits for its token
  // (HoldWaitsForToken()): its data is after the newest fence, so it applies
  // only together with the next tokened unit, and installs at that token.
  // During the open (before FinishOpen()), every tokened unit applies, so
  // the open ends at the newest token, and the units after it stay held for
  // the first catch-up. The ordered rules for a full state and the bulk rule
  // are in CheckUnitImpl(). REQUIRES: mutex held.
  Status CheckUnit(const std::vector<VersionEdit>& unit, bool is_full_state,
                   bool in_run) override;
  bool HoldWaitsForToken() const override { return hold_waits_for_token_; }

  // ManifestUnitGate. Links the new table files of `unit` into the reader
  // directory and protects them (VersionSet::protected_table_files()), before
  // the gate holds or applies the unit. REQUIRES: mutex held.
  void OnUnitRead(const std::vector<VersionEdit>& unit) override;
  Status CheckUnitImpl(const std::vector<VersionEdit>& unit, bool is_full_state,
                       bool in_run);

  // Returns true when the full state `unit` of a new writer MANIFEST, with
  // `token`, restates the reader's applied state. All three must hold:
  // 1. `token` equals the last applied token.
  // 2. The last sequence number of `unit` equals that of the last applied
  //    tokened edit (VersionSet::latest_fence_token_last_sequence()). A
  //    writer flush without a token raises the last sequence number, so an
  //    equal number means no writer data after the token.
  // 3. Every file that `unit` names is in the installed Version of its column
  //    family.
  // Condition 3 fails when an earlier pass applied the token but installed
  // nothing, unless the full state names only installed files. The full state
  // then waits for the next token. REQUIRES: mutex held.
  bool FullStateRestatesAppliedState(const std::vector<VersionEdit>& unit,
                                     const FenceToken& token) const;

  // After a complete catch-up pass: retires the fence groups through the newest
  // applied token, installs SuperVersions for the changed column families (an
  // ingestion-marked install for a bulk load or for a full state that moves the
  // reader forward, see install_marks_ingestion_) and publishes the read view.
  // REQUIRES: mutex held.
  Status InstallAndRetire(
      const std::unordered_set<ColumnFamilyData*>& cfds_changed,
      JobContext* job_context);

  // Releases the snapshots that the application did not release, so that
  // their SuperVersion references go before the column families. Only the
  // destructor calls it.
  void ReleaseLeftoverSnapshots();

  // Writes the catch-up statistics (catch_up_passes_) to the info log.
  void LogCatchUpStats() const;

  // The token of the installed writer state, and the newest token applied to
  // the catch-up builders, which is installed with the next complete pass.
  // Protected by mutex_.
  std::optional<FenceToken> installed_token_;
  std::optional<FenceToken> applied_token_;
  // A snapshot of this reader (see GetSnapshot()): the reader sequence
  // number in number_, and one referenced SuperVersion per column family. It
  // is not in DBImpl::snapshots_, because the reader never flushes or
  // compacts, so nothing needs the oldest snapshot. So the snapshot properties
  // do not count it, and GetUnixTime() and GetTimestamp() return 0.
  struct TailReaderSnapshot : public SnapshotImpl {
    UnorderedMap<uint32_t, SuperVersion*> super_versions;
  };
  // The snapshots that this reader created and has not released, so that a
  // read can reject a snapshot of another DB. Protected by snapshots_mu_,
  // which reads take instead of the DB mutex.
  port::Mutex snapshots_mu_;
  UnorderedSet<const Snapshot*> live_snapshots_;

  // Catch-up statistics for sizing and benchmarks: the number of passes, and
  // the total and the longest time of the DB mutex hold in which one pass
  // reads and applies the writer MANIFEST, installs, and deletes the file
  // links that the reader no longer uses. A second hold of the pass, for the
  // write stop and finding obsolete files, is not counted. Seals,
  // GetLatestFence(), and writes that seal a full memtable or wait on a write
  // stop wait for that time; reads do not (see the class comment). The
  // destructor writes them to the info log. Written by passes, which run under
  // the DB mutex (the catch-up thread and TEST_CatchUp()).
  std::atomic<uint64_t> catch_up_passes_{0};
  std::atomic<uint64_t> catch_up_mutex_micros_{0};
  std::atomic<uint64_t> catch_up_max_mutex_micros_{0};
  // The bulk write stop (see "Bulk loads" in the class comment). In the tail
  // reader, "hold" means only that the catch-up gate holds a unit; the stop
  // of reader writes after a bulk seal is the bulk write stop.
  // bulk_fence_ordinals_ has the fences that the reader sealed (or is
  // sealing) with wait_for_install and has not installed yet. Writes stop
  // while it has a fence at or below the reader position (UpdateWriteStop()).
  // A writer unit with ingested files applies only at one of these fences.
  // Protected by mutex_.
  std::set<uint64_t> bulk_fence_ordinals_;
  // Marks an ingestion-marked install: true from the time CheckUnitImpl()
  // applies a writer unit with ingested files, or the full state of a new
  // writer MANIFEST (or a run that holds one) that moves the reader forward,
  // until the install of that unit. A full state at the installed token
  // restates the installed state and is not marked. A full state is marked
  // because it can hold a bulk load of an old MANIFEST tail that the reader
  // could not read (see CheckUnitImpl()). The install then makes
  // ingestion_state_counter_ odd and records the last ingestion Version of each
  // changed column family in its publish window (see "Reads during a bulk
  // install" in the class comment). Protected by mutex_.
  bool install_marks_ingestion_ = false;
  // Set at the end of the open. The refresh thread does nothing before.
  bool open_finished_ = false;
  // The reason of the last gate hold in the running pass (none outside a
  // pass). Protected by mutex_.
  std::optional<Status> last_gate_status_;
  // Whether the last gate hold is a unit that waits for its token (see
  // CheckUnit()). Protected by mutex_.
  bool hold_waits_for_token_ = false;
  // The checks of a run (`in_run` = true) set full_state_seen_in_run_ when the
  // run holds a full state. The check of the run's tokened unit moves it to
  // checking_run_end_with_full_state_, so that this unit marks the install as
  // an ingestion (install_marks_ingestion_). See CheckUnit(). Protected by
  // mutex_.
  bool full_state_seen_in_run_ = false;
  bool checking_run_end_with_full_state_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
