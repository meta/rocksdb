//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/internal_stats.h"
#include "db/snapshot_impl.h"
#include "db/version_edit.h"
#include "env/file_system_tracer.h"
#include "logging/event_logger.h"
#include "options/db_options.h"
#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/lsm_edit.h"
#include "rocksdb/sst_file_writer.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class Directories;
class SystemClock;
struct JobContext;

// Owned LSM-edit policy and layout for one ingestion job. LSM-edit sequence,
// deletion and rewrite decisions use this spec; ordinary ingestion's options
// retain their separate contract, including its snapshot_consistency flag.
struct LsmEditJobSpec {
  // Target level of each file, parallel to the paths passed to Prepare().
  std::vector<int> levels;

  LsmEditDeletionMode deletion_mode = LsmEditDeletionMode::kFilesInRange;

  bool allow_replacement_file_relocation = false;

  bool merge_incoming_files = false;
  bool merge_existing_files = false;
  bool split_existing_files = false;
  bool snapshot_consistency = true;
  bool has_snapshot_checker = false;
  std::vector<bool> zero_sequence_numbers;

  // Files removed when deletion_mode is kExplicitFiles.
  std::vector<LsmEditFileDeletion> delete_files;
  std::vector<LsmEditLevelSplit> level_splits;

  // See LsmEditOptions::probe_straddling_files.
  bool probe_straddling_files = true;

  bool AllowsNoAddedFiles() const {
    return deletion_mode == LsmEditDeletionMode::kExplicitFiles &&
           (!delete_files.empty() || !level_splits.empty());
  }
  bool IsPureLevelSplit() const {
    return !level_splits.empty() && levels.empty() && delete_files.empty();
  }
  bool AddsNoData() const {
    return deletion_mode == LsmEditDeletionMode::kExplicitFiles &&
           levels.empty();
  }
};

struct KeyRangeInfo {
  // Smallest internal key in an external file or for a batch of external files.
  // unset() could be either invalid or "before all keys"
  InternalKey smallest_internal_key;
  // Largest internal key in an external file or for a batch of external files.
  // unset() could be either invalid or "after all keys"
  InternalKey largest_internal_key;

  bool unset() const {
    // Legal internal keys are at least 8 bytes.
    return smallest_internal_key.unset() || largest_internal_key.unset();
  }
};

// Helper class to apply SST file key range checks to the external files.
// XXX: using sstableKeyCompare with user comparator on internal keys is
// very broken
class ExternalFileRangeChecker {
 public:
  explicit ExternalFileRangeChecker(const Comparator* ucmp) : ucmp_(ucmp) {}

  // Operator used for sorting ranges.
  bool operator()(const KeyRangeInfo* range1,
                  const KeyRangeInfo* range2) const {
    assert(range1);
    assert(range2);
    assert(!range1->unset());
    assert(!range2->unset());
    return sstableKeyCompare(ucmp_, range1->smallest_internal_key,
                             range2->smallest_internal_key) < 0;
  }

  bool Overlaps(const KeyRangeInfo& range1, const KeyRangeInfo& range2,
                bool known_sorted = false) const {
    return Overlaps(range1, range2.smallest_internal_key,
                    range2.largest_internal_key, known_sorted);
  }
  bool Overlaps(const KeyRangeInfo& range1, const InternalKey& range2_smallest,
                const InternalKey& range2_largest,
                bool known_sorted = false) const {
    bool any_unset =
        range1.unset() || range2_smallest.unset() || range2_largest.unset();
    if (any_unset) {
      assert(!any_unset);
      return false;
    }
    if (known_sorted) {
      return sstableKeyCompare(ucmp_, range1.largest_internal_key,
                               range2_smallest) >= 0;
    }

    return sstableKeyCompare(ucmp_, range1.largest_internal_key,
                             range2_smallest) >= 0 &&
           sstableKeyCompare(ucmp_, range1.smallest_internal_key,
                             range2_largest) <= 0;
  }

  bool Contains(const KeyRangeInfo& range1, const KeyRangeInfo& range2) const {
    return Contains(range1, range2.smallest_internal_key,
                    range2.largest_internal_key);
  }
  bool Contains(const KeyRangeInfo& range1, const InternalKey& range2_smallest,
                const InternalKey& range2_largest) const {
    bool any_unset =
        range1.unset() || range2_smallest.unset() || range2_largest.unset();
    if (any_unset) {
      assert(!any_unset);
      return false;
    }
    return sstableKeyCompare(ucmp_, range1.smallest_internal_key,
                             range2_smallest) <= 0 &&
           sstableKeyCompare(ucmp_, range1.largest_internal_key,
                             range2_largest) >= 0;
  }

  void MaybeUpdateRange(const InternalKey& start_key,
                        const InternalKey& end_key, KeyRangeInfo* range) const {
    assert(range);
    if (range->smallest_internal_key.size() == 0 ||
        sstableKeyCompare(ucmp_, start_key, range->smallest_internal_key) < 0) {
      range->smallest_internal_key = start_key;
    }
    if (range->largest_internal_key.size() == 0 ||
        sstableKeyCompare(ucmp_, end_key, range->largest_internal_key) > 0) {
      range->largest_internal_key = end_key;
    }
  }

 private:
  const Comparator* ucmp_;
};

struct IngestedFileInfo : public KeyRangeInfo {
  // External file path
  std::string external_file_path;
  // Only this input is normalized; non-reset inputs retain their histories.
  bool zero_sequence_numbers = false;
  // NOTE: use below two fields for all `*Overlap*` types of checks instead of
  // smallest_internal_key.user_key() and largest_internal_key.user_key().
  // The smallest / largest user key contained in the file for key range checks.
  // These could be different from smallest_internal_key.user_key(), and
  // largest_internal_key.user_key() when user-defined timestamps are enabled,
  // because the check is about making sure the user key without timestamps part
  // does not overlap. To achieve that, the smallest user key will be updated
  // with the maximum timestamp while the largest user key will be updated with
  // the min timestamp. It's otherwise the same.
  std::string start_ukey;
  std::string limit_ukey;
  // Sequence number for keys in external file
  SequenceNumber original_seqno;
  // External file size
  uint64_t file_size;
  // total number of keys in external file
  uint64_t num_entries;
  // total number of range deletions in external file
  uint64_t num_range_deletions;
  bool entry_stats_initialized = false;
  // Id of column family this file should be ingested into
  uint32_t cf_id;
  // TableProperties read from external file
  TableProperties table_properties;
  // Version of external file
  int version;

  // FileDescriptor for the file inside the DB
  FileDescriptor fd;
  // file path that we picked for file inside the DB
  std::string internal_file_path;
  // When the file was linked, copied or written into the DB directory, i.e.
  // when this DB began holding it (FileMetaData::db_ownership_start_time)
  uint64_t db_ownership_start_time = kUnknownDbOwnershipStartTime;
  // Global sequence number that we picked for the file inside the DB
  SequenceNumber assigned_seqno = 0;
  // Level inside the DB we picked for the external file.
  int picked_level = 0;
  // Whether to copy or link the external sst file. copy_file will be set to
  // false if ingestion_options.move_files is true and underlying FS
  // supports link operation. Need to provide a default value to make the
  // undefined-behavior sanity check of llvm happy. Since
  // ingestion_options.move_files is false by default, thus copy_file is true
  // by default.
  bool copy_file = true;
  // The checksum of ingested file
  std::string file_checksum;
  // The name of checksum function that generate the checksum
  std::string file_checksum_func_name;
  // The temperature of the file to be ingested
  Temperature file_temperature = Temperature::kUnknown;
  // Unique id of the file to be ingested
  UniqueId64x2 unique_id{};
  // Whether the external file should be treated as if it has user-defined
  // timestamps or not. If this flag is false, and the column family enables
  // UDT feature, the file will have min-timestamp artificially padded to its
  // user keys when it's read. Since it will affect how `TableReader` reads a
  // table file, it's defaulted to optimize for the majority of the case where
  // the user key's format in the external file matches the column family's
  // setting.
  bool user_defined_timestamps_persisted = true;

  // Whether Lmax commit-time table opening should prefetch index/filter blocks.
  bool prefetch_lmax_index_and_filter_blocks = true;

  // Whether RocksDB generated this file as part of the ingestion job. Such a
  // file is already in the DB directory and must not be unlinked as a caller
  // input when move_files is enabled.
  bool generated_for_ingestion = false;
  bool table_creation_announced = false;
  bool existing_file = false;
  bool registered_with_sst_file_manager = false;
  uint64_t oldest_ancestor_time = 0;

  SequenceNumber largest_seqno = kMaxSequenceNumber;
  SequenceNumber smallest_seqno = kMaxSequenceNumber;

  // Level this file must be installed at, as declared through
  // DB::ApplyLsmEdit(). Negative means the job picks the level itself.
  int declared_level = -1;
};

// A batch of files.
struct FileBatchInfo : public KeyRangeInfo {
  autovector<IngestedFileInfo*> files;
  // When true, `smallest_internal_key` and `largest_internal_key` will be
  // tracked and updated as new file get added via `AddFile`. When false, we
  // bypass this tracking. This is used when the all input external files
  // are already checked and not overlapping, and they just need to be added
  // into one default batch.
  bool track_batch_range;

  void AddFile(IngestedFileInfo* file,
               const ExternalFileRangeChecker& key_range_checker) {
    assert(file);
    files.push_back(file);
    if (track_batch_range) {
      key_range_checker.MaybeUpdateRange(file->smallest_internal_key,
                                         file->largest_internal_key, this);
    }
  }

  explicit FileBatchInfo(bool _track_batch_range)
      : track_batch_range(_track_batch_range) {}
};

// Determines the file_creation_time and oldest_ancestor_time to record in the
// MANIFEST for an ingested or imported file, from the times carried by the
// file or its import metadata (0 = unknown) and the current time `now`
// (0 = unknown). A known carried time is kept unless it is later than `now`,
// which suggests an unreliable clock, so it is logged as a warning and
// replaced by `now`. An unknown file_creation_time becomes `now`, and an
// unknown oldest ancestor time becomes the resolved file_creation_time, an
// upper bound on when the data was written.
void ResolveExternalFileTimes(const std::string& file_path,
                              uint64_t carried_file_creation_time,
                              uint64_t carried_oldest_ancestor_time,
                              uint64_t now, Logger* info_log,
                              uint64_t* file_creation_time,
                              uint64_t* oldest_ancestor_time);

// Implements `reject_too_old_file` (IngestExternalFileOptions and
// ImportColumnFamilyOptions) for one file, using the file's creation time
// carried by the file or its import metadata, and the file's table properties
// (times of 0 = unknown). Returns InvalidArgument (and logs a warning) if, as
// of `now`,
// * for leveled or universal compaction, the file's contents (per
//   `file_creation_time`) are older than periodic_compaction_seconds, or
// * for FIFO compaction, its newest data, estimated as FIFO TTL compaction
//   does (the newest key time table property, else the oldest ancestor time
//   table property, else `file_creation_time`), is older than ttl.
// `mutable_cf_options` must be sanitized (as in a SuperVersion), so that these
// are the effective limits.
Status CheckExternalFileNotTooOld(const std::string& file_path,
                                  uint64_t file_creation_time,
                                  const TableProperties& table_properties,
                                  uint64_t now,
                                  CompactionStyle compaction_style,
                                  const MutableCFOptions& mutable_cf_options,
                                  Logger* info_log);

// Stages changes for one column family against a referenced SuperVersion.
// Preparation links or copies inputs, builds requested rewrites and records
// validated file identities without holding the DB mutex. The DB driver
// revalidates the destination before Run constructs the VersionEdit with writes
// stopped and the mutex held. Reservations protect the edit through
// installation; cleanup releases staged data while preserving quarantined
// outputs.
class ExternalSstFileIngestionJob {
 public:
  ExternalSstFileIngestionJob(
      VersionSet* versions, ColumnFamilyDataRef cfd_ref,
      const ImmutableDBOptions& db_options,
      const MutableDBOptions& mutable_db_options, const EnvOptions& env_options,
      const ShardedSnapshotList* db_snapshots,
      const IngestExternalFileOptions& ingestion_options,
      std::optional<LsmEditJobSpec> lsm_edit_spec, Directories* directories,
      EventLogger* event_logger, const std::shared_ptr<IOTracer>& io_tracer,
      std::shared_ptr<JobContext> rewrite_snapshot_context, int job_id)
      : cfd_ref_(std::move(cfd_ref)),
        clock_(db_options.clock),
        fs_(db_options.fs, io_tracer),
        versions_(versions),
        cfd_(cfd_ref_.get()),
        ucmp_(cfd_ ? cfd_->user_comparator() : nullptr),
        file_range_checker_(ucmp_),
        db_options_(db_options),
        mutable_db_options_(mutable_db_options),
        env_options_(env_options),
        db_snapshots_(db_snapshots),
        ingestion_options_(ingestion_options),
        lsm_edit_spec_(std::move(lsm_edit_spec)),
        rewrite_snapshot_context_(std::move(rewrite_snapshot_context)),
        directories_(directories),
        event_logger_(event_logger),
        job_start_time_(clock_->NowMicros()),
        job_id_(job_id),
        max_assigned_seqno_(0),
        io_tracer_(io_tracer) {
    assert(directories != nullptr);
    assert(cfd_);
    assert(ucmp_);
  }

  // No copying allowed
  ExternalSstFileIngestionJob(const ExternalSstFileIngestionJob&) = delete;
  ExternalSstFileIngestionJob& operator=(const ExternalSstFileIngestionJob&) =
      delete;
  ExternalSstFileIngestionJob(ExternalSstFileIngestionJob&&) = delete;
  ExternalSstFileIngestionJob& operator=(ExternalSstFileIngestionJob&&) =
      delete;

  ~ExternalSstFileIngestionJob() {
    UnregisterRange(/*restore_compaction_candidates=*/false);
  }

  ColumnFamilyData* GetColumnFamilyData() const { return cfd_; }

  const IngestExternalFileOptions& GetIngestionOptions() const {
    return ingestion_options_;
  }

  // Stage inputs and requested rewrites, validate their histories and record
  // probes against `sv`. REQUIRES: DB mutex not held; `sv` referenced
  // throughout.
  Status Prepare(const std::vector<std::string>& external_files_paths,
                 const std::vector<std::string>& files_checksums,
                 const std::vector<std::string>& files_checksum_func_names,
                 const std::vector<const PreparedFileInfo*>& file_infos,
                 const std::optional<RangeOpt>& atomic_replace_range,
                 const Temperature& file_temperature, uint64_t next_file_number,
                 SuperVersion* sv);

  // Check if we need to flush the memtable before running the ingestion job
  // This will be true if the files we are ingesting are overlapping with any
  // key range in the memtable.
  //
  // @param super_version A referenced SuperVersion that will be held for the
  //    duration of this function.
  //
  // Thread-safe
  Status NeedsFlush(bool* flush_needed, SuperVersion* super_version);

  // Reject currently known admission failures before write queues are entered.
  // Referenced SuperVersion; DB mutex not held. Run() rechecks after fencing.
  Status ValidateLsmEditBeforeWriteStall(SuperVersion* sv) const;

  void SetFlushedBeforeRun() { flushed_before_run_ = true; }
  void PreserveQuarantinedFiles(const autovector<uint64_t>& files);

  // Probe previously unseen straddlers against a referenced SuperVersion.
  // REQUIRES: DB mutex not held.
  Status RefreshStraddlingFileProbes(SuperVersion* sv);
  bool ShouldProbeStraddlingFiles() const;
  bool NeedsSurvivingSequenceValidation() const;
  Status ValidatePreservedRangeFlushBoundary(SuperVersion* sv) const;
  // Call without the DB mutex, while the supplied Version remains referenced.
  Status RevalidateDeclaredLevelSurvivors(
      const VersionStorageInfo* vstorage) const;

  // Will execute the ingestion job and prepare edit() to be applied.
  // REQUIRES: Mutex held
  Status Run();

  // Prevent new compaction picks after write-queue admission through validation
  // and installation. The preliminary flush runs before this gate.
  // REQUIRES: Mutex held. Released by UnregisterRange(), including failed Run.
  void BeginLsmEditInstallation();

  // Register key range involved in this ingestion job
  // to prevent key range conflict with other ongoing compaction/file ingestion.
  // Also marks the existing files this job deletes (atomic replace) as being
  // compacted, so that no compaction picks them while LogAndApply() releases
  // the DB mutex to write the MANIFEST.
  // REQUIRES: Mutex held
  void RegisterRange();

  // Unregister key range registered for this ingestion job, and clear the
  // being-compacted mark set by RegisterRange() on replaced files.
  // Restore compaction eligibility when the commit failed.
  // REQUIRES: Mutex held
  void UnregisterRange(bool restore_compaction_candidates);

  // Update column family stats.
  // REQUIRES: Mutex held
  void UpdateStats();

  // Cleanup after successful/failed job
  void Cleanup(const Status& status);

  VersionEdit* edit() { return &edit_; }
  const VersionEdit* edit() const { return &edit_; }

  const autovector<IngestedFileInfo>& files_to_ingest() const {
    return files_to_ingest_;
  }

  // Return the maximum assigned sequence number for all files in this job.
  // When allow_db_generated_files = false, we may assign global sequence
  // numbers to ingested files. The global sequence numbers are sequence numbers
  // following versions_->LastSequence().
  // When allow_db_generated_files = true, we ingest files that already have
  // sequence numbers assigned. max_assigned_seqno_ will be the max sequence
  // number among ingested files.
  SequenceNumber MaxAssignedSequenceNumber() const {
    return max_assigned_seqno_;
  }

  // Max threads requested for opening this job's files during commit, from the
  // per-CF IngestExternalFileOptions.
  int file_opening_threads() const {
    return ingestion_options_.file_opening_threads;
  }

  bool IsLsmEdit() const { return lsm_edit_spec_.has_value(); }

  bool RequiresLsmEditSnapshotFence() const {
    return lsm_edit_spec_ && !lsm_edit_spec_->IsPureLevelSplit();
  }

  void SetLsmEditVersionNumber(uint64_t version_number) {
    assert(IsLsmEdit());
    lsm_edit_version_number_ = version_number;
  }

  uint64_t LsmEditVersionNumber() const { return lsm_edit_version_number_; }

  bool AssignsLsmEditGlobalSeqnos() const {
    return assign_lsm_edit_global_seqnos_;
  }

  size_t NumFilesToPrepare(
      size_t num_external_files,
      const std::optional<RangeOpt>& atomic_replace_range) const;

  // Merge another already-Prepare()d job for the SAME column family into this
  // one so both sets of files are committed by a single Run(). The other job's
  // files are appended after this job's, so for any overlapping keys the other
  // job's data wins via a higher assigned sequence number -- the same semantics
  // as passing all the files to a single ingestion call in this order. The
  // other job is left empty.
  Status MergeForSameColumnFamily(ExternalSstFileIngestionJob* other);

 private:
  bool SupportsAtomicReplaceRangeTombstone() const;

  bool CanUseAtomicReplaceRangeTombstone(
      const std::optional<RangeOpt>& atomic_replace_range) const;

  bool HasPartialOverlap(const VersionStorageInfo* vstorage) const;
  Status ValidateDeclaredLevelPlacement(SuperVersion* sv);
  bool DeclaredFileFitsInStorage(
      const IngestedFileInfo* file, int level,
      const VersionStorageInfo* storage,
      const VersionEdit::DeletedFiles& deleted) const;
  Status RevalidateStraddlingFileProbes(
      const autovector<std::pair<int, const FileMetaData*>>& files) const;

  // Prepare and pre-admission Refresh probe their referenced Versions.
  // Refresh after queue admission includes files published by preflush.
  // Run revalidates retained straddler identities against the checked set;
  // subsequent layout changes return TryAgain.
  Status PrepareStraddlingFileProbes(SuperVersion* sv);

  Status PrepareAtomicReplaceRangeTombstone(const Slice& start,
                                            const Slice& limit,
                                            uint64_t file_number,
                                            SuperVersion* super_version);

  void ActivateAtomicReplaceRangeTombstone();

  Status PickLsmEditTombstoneLevel(
      const autovector<std::pair<int, const FileMetaData*>>& straddling_files);

  void RelocateLsmEditReplacementFiles(int tombstone_level);

  // Implements merge_incoming_files, optionally including destination inputs.
  Status MergeIncomingFiles(SuperVersion* sv, uint64_t next_file_number);
  FSDirectory* GetDataDir(size_t path_id) const;
  // Implements split_existing_files around the incoming range's two bounds.
  Status SplitExistingFiles(SuperVersion* sv, uint64_t next_file_number);
  // Implements level_splits across every selected SST and arbitrary cut points.
  Status SplitDeclaredLevels(SuperVersion* sv, uint64_t next_file_number);
  Status ValidateLevelSplits() const;
  // Tests the fresh-sequence contract documented in rocksdb/lsm_edit.h.
  bool QualifiesForLsmEditGlobalSeqnos() const;
  Status ValidateLevelSplitSurvivors(const VersionStorageInfo* storage) const;
  std::vector<Slice> FileSplitPoints(const FileMetaData& file,
                                     const LsmEditLevelSplit& split) const;

  void SelectExistingMergeInputs(int level, const KeyRangeInfo& incoming_range,
                                 SuperVersion* sv);
  Status AddRewrittenExistingFileDeletions(const VersionStorageInfo* storage);

  // Writes one output for a merge or split partition; output_bounds clips
  // entries/tombstones for a split and is null for a full merged output.
  Status BuildMergedFile(const std::vector<IngestedFileInfo*>& inputs,
                         int level, uint64_t file_number, SuperVersion* sv,
                         IngestedFileInfo* output,
                         const RangeOpt* output_bounds);

  Status ResetTableReader(const std::string& external_file,
                          uint64_t new_file_number,
                          bool user_defined_timestamps_persisted,
                          SuperVersion* sv, IngestedFileInfo* file_to_ingest,
                          std::unique_ptr<TableReader>* table_reader);

  // Read the external file's table properties to do various sanity checks and
  // populates certain fields in `IngestedFileInfo` according to some table
  // properties.
  // In some cases when sanity check passes, `table_reader` could be reset with
  // different options. For example: when external file does not contain
  // timestamps while column family enables UDT in Memtables only feature.
  Status SanityCheckTableProperties(const std::string& external_file,
                                    const TableProperties& props,
                                    IngestedFileInfo* file_to_ingest);

  // Open the external file and populate `file_to_ingest` with all the
  // external information we need to ingest this file. When
  // `prepared_file_info` is non-null, its caller-supplied metadata is reused
  // instead of opening and scanning the file.
  Status GetIngestedFileInfo(const std::string& external_file,
                             uint64_t new_file_number,
                             const PreparedFileInfo* prepared_file_info,
                             IngestedFileInfo* file_to_ingest,
                             SuperVersion* sv);

  // Acquire the per-file metadata from the caller-supplied opaque
  // `PreparedFileInfo` (produced by SstFileWriter::Finish) instead of opening
  // the file.
  Status GetIngestedFileInfoFromFileInfo(
      const std::string& external_file,
      const PreparedFileInfo& prepared_file_info,
      IngestedFileInfo* file_to_ingest);

  // Acquire the per-file metadata by opening the external file and scanning it
  // (table properties, sequence number bounds, and boundary keys including any
  // range-tombstone extensions). Used when no file_info is available. The
  // opened `TableReader` is returned via `*table_reader` so the caller can
  // reuse it (e.g. to verify the file checksum) without re-opening the file.
  Status GetIngestedFileInfoFromFile(
      const std::string& external_file, uint64_t new_file_number,
      IngestedFileInfo* file_to_ingest, SuperVersion* sv,
      std::unique_ptr<TableReader>* out_table_reader);

  // If the input files' key range overlaps themselves, this function divides
  // them in the user specified order into multiple batches. Where the files
  // within a batch do not overlap with each other, but key range could overlap
  // between batches.
  // If the input files' key range don't overlap themselves, they always just
  // make one batch.
  void DivideInputFilesIntoBatches();

  // Returns whether any two files in `files` have overlapping key ranges, by
  // sorting the file ranges and checking adjacent pairs.
  bool ComputeFilesOverlap(const autovector<IngestedFileInfo>& files) const;

  // Assign level for the files in one batch. The files within one batch are not
  // overlapping, and we assign level to each file one after another.
  // If `prev_batch_uppermost_level` is specified, all files in this batch will
  // be assigned to levels that are higher than `prev_batch_uppermost_level`.
  // The uppermost level used by this batch of files is tracked too, so that it
  // can be used by the next batch.
  // REQUIRES: Mutex held
  Status AssignLevelsForOneBatch(FileBatchInfo& batch, bool force_global_seqno,
                                 SequenceNumber* last_seqno,
                                 int* batch_uppermost_level,
                                 std::optional<int> prev_batch_uppermost_level);

  // Assign `file_to_ingest` the appropriate sequence number and the lowest
  // possible level that it can be ingested to according to compaction_style.
  // If `prev_batch_uppermost_level` is specified, the file will only be
  // assigned to levels tha are higher than `prev_batch_uppermost_level`.
  // REQUIRES: Mutex held
  Status AssignLevelAndSeqnoForIngestedFile(
      bool force_global_seqno, CompactionStyle compaction_style,
      SequenceNumber last_seqno, IngestedFileInfo* file_to_ingest,
      SequenceNumber* assigned_seqno,
      std::optional<int> prev_batch_uppermost_level);

  // Validate the levels declared through DB::ApplyLsmEdit() and record each on
  // its IngestedFileInfo. `external_files_paths` is only used for error
  // messages.
  Status RecordDeclaredLevels(
      const std::vector<std::string>& external_files_paths);

  // Assign the generated covering tombstone first, followed by replacement
  // files from deeper to shallower levels, preserving input order within L0.
  // REQUIRES: Mutex held
  Status AssignLsmEditGlobalSequenceNumbers(SequenceNumber last_seqno);

  // Verify that overlapping files declared at different levels preserve the
  // LSM invariant that an entry in the shallower level is newer than an
  // intersecting entry in the deeper level, or both points have sequence zero
  // and use source priority. Overlapping L0 runs use input order and may tie.
  // A range tombstone must be strictly newer than the points it deletes.
  Status ValidateDeclaredLevelSequenceOrder(SuperVersion* super_version);

  // Verify that added files also preserve sequence-number ordering against
  // overlapping live files not removed by this edit.
  // Preparation uses a pinned Version and runs without the DB mutex.
  Status ValidateDeclaredLevelSurvivingFileSequenceOrder(
      SuperVersion* super_version);
  struct DeclaredLevelSurvivor {
    size_t added_index;
    int level;
    const FileMetaData* file;
  };
  std::vector<DeclaredLevelSurvivor> GetDeclaredLevelSurvivors(
      const VersionStorageInfo* vstorage,
      const VersionEdit::DeletedFiles& deleted) const;

  // Add `file` to edit_ and to the synthetic compaction inputs that block
  // concurrent compactions until the MANIFEST edit is durable.
  Status DeleteLiveFile(int level, const FileMetaData* file);

  // Validate the caller-declared deletions against the current Version and
  // add them to edit_.
  // REQUIRES: Mutex held
  Status AddExplicitFileDeletions(const VersionStorageInfo* vstorage);

  // Validate the level `file_to_ingest` declared through DB::ApplyLsmEdit()
  // and record it as the picked level. Sequence assignment, including eligible
  // sequence-zero replacements, is handled separately.
  // REQUIRES: Mutex held
  Status UseDeclaredLevelForIngestedFile(IngestedFileInfo* file_to_ingest);

  // Like IngestedFileFitInLevel(), but ignores the files this job is about to
  // remove, so a declared level occupied only by doomed files is still usable.
  // REQUIRES: Mutex held
  bool DeclaredFileFitsInLevel(const IngestedFileInfo* file_to_ingest,
                               int level) const;

  // Verify that no key in [start, limit) survives outside the files the edit
  // is about to delete, so that installing `add_files` with their own sequence
  // numbers cannot shadow or resurrect existing data. `straddling_files` are
  // the files that overlap the range without being contained in it, paired
  // with their level; each is probed with an iterator.
  // REQUIRES: Referenced SuperVersion; DB mutex not held.
  Status ProbeStraddlingFiles(
      SuperVersion* super_version,
      const autovector<std::pair<int, const FileMetaData*>>& straddling_files,
      bool* contains_entries);

  // File that we want to ingest behind always goes to the lowest level;
  // we just check that it fits in the level, that the CF allows ingest_behind,
  // and that we don't have 0 seqnums at the upper levels.
  // REQUIRES: Mutex held
  Status CheckLevelForIngestedBehindFile(IngestedFileInfo* file_to_ingest);

  // Set the file's assigned global sequence number to `seqno`.
  Status AssignGlobalSeqnoForIngestedFile(IngestedFileInfo* file_to_ingest,
                                          SequenceNumber seqno);

  // Check if `file_to_ingest` can fit in level `level`
  // REQUIRES: Mutex held
  bool IngestedFileFitInLevel(const IngestedFileInfo* file_to_ingest,
                              int level);

  // Helper function to obtain the smallest and largest sequence number from a
  // file. When OK is returned, file_to_ingest->smallest_seqno and
  // file_to_ingest->largest_seqno will be updated.
  Status GetSeqnoBoundaryForFile(TableReader* table_reader, SuperVersion* sv,
                                 IngestedFileInfo* file_to_ingest,
                                 bool allow_data_in_errors);

  // Create equivalent `Compaction` objects to this file ingestion job
  // , which will be used to check range conflict with other ongoing
  // compactions.
  Status CreateEquivalentFileIngestingCompactions();

  // Add `file` at `level` to the files deleted by this job's atomic replace.
  // Fails if `file` is already being compacted.
  // REQUIRES: Mutex held
  Status AddFileToReplace(int level, FileMetaData* file);

  // Remove all the internal files created, called when ingestion job fails.
  void DeleteInternalFiles();
  Status RegisterGeneratedFile(IngestedFileInfo* file);
  Status DeleteInternalFile(IngestedFileInfo* file);

  // Releases last, after snapshots, table readers and staged-file metadata.
  ColumnFamilyDataRef cfd_ref_;
  SystemClock* clock_;
  FileSystemPtr fs_;
  VersionSet* versions_;
  ColumnFamilyData* cfd_;
  const Comparator* ucmp_;
  ExternalFileRangeChecker file_range_checker_;
  const ImmutableDBOptions& db_options_;
  // Preparation runs without the DB mutex; retain owned option snapshots.
  const MutableDBOptions mutable_db_options_;
  const EnvOptions env_options_;
  const ShardedSnapshotList* db_snapshots_;
  autovector<IngestedFileInfo> files_to_ingest_;
  autovector<IngestedFileInfo> merged_input_files_;
  autovector<IngestedFileInfo> merged_existing_files_;
  // Original identities replaced by destination merge/split outputs.
  std::vector<LsmEditFileDeletion> rewritten_existing_deletions_;
  // Sorted identities whose sequence histories were validated in preparation;
  // newly flushed L0 files can also pass commit via strict metadata ordering.
  std::vector<std::pair<int, uint64_t>> prepared_sequence_survivors_;
  VersionEdit::DeletedFiles sequence_validation_deletions_;
  SequenceNumber max_merged_input_seqno_ = 0;
  std::vector<FileBatchInfo> file_batches_to_ingest_;
  const IngestExternalFileOptions ingestion_options_;
  // Set when this job backs a DB::ApplyLsmEdit() call rather than an ingestion.
  const std::optional<LsmEditJobSpec> lsm_edit_spec_;
  bool requires_source_priority_for_equal_sequences_ = false;
  // History pinned while rewriting live files or merging snapshot-visible
  // inputs; shared by all column families prepared in this call.
  std::shared_ptr<JobContext> rewrite_snapshot_context_;
  bool assign_lsm_edit_global_seqnos_ = false;
  std::optional<KeyRangeInfo> atomic_replace_range_;
  std::optional<IngestedFileInfo> atomic_replace_range_tombstone_;
  bool atomic_replace_range_tombstone_active_{false};
  Directories* directories_;
  EventLogger* event_logger_;
  VersionEdit edit_;
  uint64_t job_start_time_;
  int job_id_;
  SequenceNumber max_assigned_seqno_;
  uint64_t lsm_edit_version_number_ = 0;
  // Set in ExternalSstFileIngestionJob::Prepare(), if true all files are
  // ingested in L0
  bool files_overlap_{false};
  std::shared_ptr<IOTracer> io_tracer_;

  // Flag indicating whether the column family is flushed after `Prepare` and
  // before `Run`.
  bool flushed_before_run_{false};
  bool lsm_edit_installation_registered_{false};

  // Below are variables used in (un)registering range for this ingestion job
  //
  // FileMetaData used in inputs of compactions equivalent to this ingestion
  // job
  std::vector<FileMetaData*> compaction_input_metdatas_;
  // Live files this edit deletes. These are real Version metadata pointers, not
  // copies, so their being_compacted flag is cleared before unregistering.
  std::vector<std::pair<int, const FileMetaData*>>
      deleted_file_compaction_inputs_;
  // Compactions equivalent to this ingestion job
  std::vector<Compaction*> file_ingesting_compactions_;

  // Retain the current Version until deleted-file reservations are released.
  Version* files_to_replace_version_{nullptr};
  // Immutable file identities whose contents were checked against the edit's
  // range. Nonempty identities can be retained only by a covering tombstone.
  std::set<std::pair<int, uint64_t>> prepared_empty_straddlers_;
  std::set<std::pair<int, uint64_t>> prepared_nonempty_straddlers_;
  // Failed MANIFEST writes can leave these outputs needed by recovery.
  std::set<uint64_t> quarantined_files_;
  bool declared_placement_validated_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
