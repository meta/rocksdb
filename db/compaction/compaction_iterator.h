//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/blob/blob_index.h"
#include "db/column_family.h"
#include "db/compaction/compaction.h"
#include "db/compaction/compaction_iteration_stats.h"
#include "db/dbformat.h"
#include "db/merge_helper.h"
#include "db/pinned_iterators_manager.h"
#include "db/range_del_aggregator.h"
#include "db/snapshot_checker.h"
#include "db/version_set.h"
#include "options/cf_options.h"
#include "port/likely.h"
#include "rocksdb/compaction_filter.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/types.h"
#include "rocksdb/wide_columns.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

class BlobFileBuilder;
class BlobFileCache;
class BlobFetcher;
class Version;
class MissingBlobRepairIterator;
class PrefetchBufferCollection;
class FilePrefetchBuffer;
class Version;

// Internal implementation of WideColumnBlobResolver for compaction.
// This class enables lazy loading of blob column values during compaction
// filter processing.
class CompactionBlobResolver : public WideColumnBlobResolver {
 public:
  CompactionBlobResolver()
      : columns_(nullptr),
        blob_columns_(nullptr),
        blob_fetcher_(nullptr),
        prefetch_buffers_(nullptr),
        iter_stats_(nullptr) {}

  // Set the fixed context (blob fetcher, prefetch buffers, stats) once.
  void Init(BlobFetcher* blob_fetcher,
            PrefetchBufferCollection* prefetch_buffers,
            CompactionIterationStats* iter_stats);

  Status ResolveColumn(size_t column_index, Slice* resolved_value) override;
  bool IsBlobColumn(size_t column_index) const override;
  size_t NumColumns() const override;
  Status resolve_status() const {
    if (!resolve_error_.has_value()) {
      return Status::OK();
    }
    return *resolve_error_;
  }

  // Reset the resolver for a new entity. Clears resolved cache.
  void Reset(const Slice& user_key, const std::vector<WideColumn>* columns,
             const std::vector<std::pair<size_t, BlobIndex>>* blob_columns,
             bool track_resolve_error = false);

 private:
  Slice user_key_;
  const std::vector<WideColumn>* columns_;
  const std::vector<std::pair<size_t, BlobIndex>>* blob_columns_;
  BlobFetcher* blob_fetcher_;
  PrefetchBufferCollection* prefetch_buffers_;
  CompactionIterationStats* iter_stats_;
  bool track_resolve_error_ = false;

  // Cache for resolved blob values to avoid re-fetching. Uses a vector of
  // (column_index, PinnableSlice) pairs -- typical entities have few blob
  // columns (<5), making linear scan cheaper than hash map overhead.
  std::vector<std::pair<size_t, std::unique_ptr<PinnableSlice>>>
      resolved_cache_;
  // Sticky resolver error for the current entity. This is enabled only for the
  // lazy FilterV4 path so compaction can still fail even if the filter
  // notices the error and returns kKeep.
  std::optional<Status> resolve_error_;
};

// A wrapper of internal iterator whose purpose is to count how
// many entries there are in the iterator.
class SequenceIterWrapper : public InternalIterator {
 public:
  SequenceIterWrapper(InternalIterator* iter, const Comparator* cmp,
                      bool need_count_entries)
      : icmp_(cmp),
        inner_iter_(iter),
        need_count_entries_(need_count_entries) {}
  bool Valid() const override { return inner_iter_->Valid(); }
  Status status() const override { return inner_iter_->status(); }
  void Next() override {
    if (!inner_iter_->IsDeleteRangeSentinelKey()) {
      num_itered_++;
    }
    inner_iter_->Next();
  }
  void Seek(const Slice& target) override {
    if (!need_count_entries_) {
      has_num_itered_ = false;
      inner_iter_->Seek(target);
    } else {
      // Need to count total number of entries,
      // so we do Next() rather than Seek().
      while (inner_iter_->Valid() &&
             icmp_.Compare(inner_iter_->key(), target) < 0) {
        Next();
      }
    }
  }
  Slice key() const override { return inner_iter_->key(); }
  Slice value() const override { return inner_iter_->value(); }

  // Unused InternalIterator methods
  void SeekToFirst() override { assert(false); }
  void Prev() override { assert(false); }
  void SeekForPrev(const Slice& /* target */) override { assert(false); }
  void SeekToLast() override { assert(false); }

  uint64_t NumItered() const { return num_itered_; }
  bool HasNumItered() const { return has_num_itered_; }
  bool IsDeleteRangeSentinelKey() const override {
    assert(Valid());
    return inner_iter_->IsDeleteRangeSentinelKey();
  }

 private:
  InternalKeyComparator icmp_;
  InternalIterator* inner_iter_;  // not owned
  uint64_t num_itered_ = 0;
  bool need_count_entries_;
  bool has_num_itered_ = true;
};

class CompactionIterator {
 public:
  // A wrapper around Compaction. Has a much smaller interface, only what
  // CompactionIterator uses. Tests can override it.
  class CompactionProxy {
   public:
    virtual ~CompactionProxy() = default;

    virtual int level() const = 0;

    virtual bool KeyNotExistsBeyondOutputLevel(
        const Slice& user_key, std::vector<size_t>* level_ptrs) const = 0;

    virtual bool bottommost_level() const = 0;

    virtual int number_levels() const = 0;

    // Result includes timestamp if user-defined timestamp is enabled.
    virtual Slice GetLargestUserKey() const = 0;

    virtual bool allow_ingest_behind() const = 0;

    virtual bool allow_mmap_reads() const = 0;

    virtual bool enable_blob_garbage_collection() const = 0;

    virtual bool enable_blob_indirection() const = 0;
    virtual double blob_garbage_collection_age_cutoff() const = 0;

    virtual uint64_t blob_compaction_readahead_size() const = 0;

    virtual const Version* input_version() const = 0;

    virtual bool DoesInputReferenceBlobFiles() const = 0;

    virtual const Compaction* real_compaction() const = 0;

    virtual bool SupportsPerKeyPlacement() const = 0;
  };

  class RealCompaction : public CompactionProxy {
   public:
    explicit RealCompaction(const Compaction* compaction)
        : compaction_(compaction) {
      assert(compaction_);
    }

    int level() const override { return compaction_->level(); }

    bool KeyNotExistsBeyondOutputLevel(
        const Slice& user_key, std::vector<size_t>* level_ptrs) const override {
      return compaction_->KeyNotExistsBeyondOutputLevel(user_key, level_ptrs);
    }

    bool bottommost_level() const override {
      return compaction_->bottommost_level();
    }

    int number_levels() const override { return compaction_->number_levels(); }

    // Result includes timestamp if user-defined timestamp is enabled.
    Slice GetLargestUserKey() const override {
      return compaction_->GetLargestUserKey();
    }

    bool allow_ingest_behind() const override {
      return compaction_->immutable_options().cf_allow_ingest_behind ||
             compaction_->immutable_options().allow_ingest_behind;
    }

    bool allow_mmap_reads() const override {
      return compaction_->immutable_options().allow_mmap_reads;
    }

    bool enable_blob_garbage_collection() const override {
      return compaction_->enable_blob_garbage_collection();
    }

    bool enable_blob_indirection() const override {
      return compaction_->mutable_cf_options().enable_blob_indirection;
    }

    double blob_garbage_collection_age_cutoff() const override {
      return compaction_->blob_garbage_collection_age_cutoff();
    }

    uint64_t blob_compaction_readahead_size() const override {
      return compaction_->mutable_cf_options().blob_compaction_readahead_size;
    }

    const Version* input_version() const override {
      return compaction_->input_version();
    }

    bool DoesInputReferenceBlobFiles() const override {
      return compaction_->DoesInputReferenceBlobFiles();
    }

    const Compaction* real_compaction() const override { return compaction_; }

    bool SupportsPerKeyPlacement() const override {
      return compaction_->SupportsPerKeyPlacement();
    }

   private:
    const Compaction* compaction_;
  };

  // @param must_count_input_entries Controls input entry counting accuracy vs
  // performance:
  //   - If true: `NumInputEntryScanned()` always returns the exact count of
  //   input keys
  //     scanned. The iterator will use sequential `Next()` calls instead of
  //     `Seek()` to maintain count accuracy as `Seek()` will not count the
  //     skipped input entries, which is slower but guarantees correctness.
  //   - If false: `NumInputEntryScanned()` returns the count only if no
  //   `Seek()` operations
  //     were performed on the input iterator. When compaction filters request
  //     skipping ranges of keys or other optimizations trigger seek operations,
  //     the count becomes unreliable. Always call `HasNumInputEntryScanned()`
  //     first to verify if the count is accurate before using
  //     `NumInputEntryScanned()`.
  CompactionIterator(
      InternalIterator* input, const Comparator* cmp, MergeHelper* merge_helper,
      SequenceNumber last_sequence, std::vector<SequenceNumber>* snapshots,
      SequenceNumber earliest_snapshot,
      SequenceNumber earliest_write_conflict_snapshot,
      SequenceNumber job_snapshot, const SnapshotChecker* snapshot_checker,
      Env* env, bool report_detailed_time,
      CompactionRangeDelAggregator* range_del_agg,
      BlobFileBuilder* blob_file_builder, bool allow_data_in_errors,
      bool enforce_single_del_contracts,
      const std::atomic<bool>& manual_compaction_canceled,
      bool must_count_input_entries, bool allow_blob_index_flattening,
      const Compaction* compaction = nullptr,
      const CompactionFilter* compaction_filter = nullptr,
      const std::atomic<bool>* shutting_down = nullptr,
      const std::shared_ptr<Logger> info_log = nullptr,
      const std::string* full_history_ts_low = nullptr,
      std::optional<SequenceNumber> preserve_seqno_min = {},
      const Version* input_version = nullptr,
      Env::IOActivity blob_read_io_activity = Env::IOActivity::kCompaction,
      std::optional<uint64_t> blob_gc_cutoff_file_number = {});

  // Constructor with custom CompactionProxy, used for tests.
  CompactionIterator(
      InternalIterator* input, const Comparator* cmp, MergeHelper* merge_helper,
      SequenceNumber last_sequence, std::vector<SequenceNumber>* snapshots,
      SequenceNumber earliest_snapshot,
      SequenceNumber earliest_write_conflict_snapshot,
      SequenceNumber job_snapshot, const SnapshotChecker* snapshot_checker,
      Env* env, bool report_detailed_time,
      CompactionRangeDelAggregator* range_del_agg,
      BlobFileBuilder* blob_file_builder, bool allow_data_in_errors,
      bool enforce_single_del_contracts,
      const std::atomic<bool>& manual_compaction_canceled,
      std::unique_ptr<CompactionProxy> compaction,
      bool must_count_input_entries, bool allow_blob_index_flattening,
      const CompactionFilter* compaction_filter = nullptr,
      const std::atomic<bool>* shutting_down = nullptr,
      const std::shared_ptr<Logger> info_log = nullptr,
      const std::string* full_history_ts_low = nullptr,
      std::optional<SequenceNumber> preserve_seqno_min = {},
      const Version* input_version = nullptr,
      Env::IOActivity blob_read_io_activity = Env::IOActivity::kCompaction,
      std::optional<uint64_t> blob_gc_cutoff_file_number = {});

  ~CompactionIterator();

  void ResetRecordCounts();

  // Non-compaction table-file creation (e.g., flush/recovery) can still need
  // blob resolution when direct-write wide entities already contain blob
  // references. Plumb a fetcher explicitly in those cases.
  void SetBlobFetcher(const Version* version, BlobFileCache* blob_file_cache,
                      Env::IOActivity io_activity,
                      bool allow_write_path_fallback);

  // Install before the first seek; the normalizer must outlive this iterator.
  void SetMissingBlobRepairIterator(const MissingBlobRepairIterator* iterator) {
    assert(key_.empty());
    missing_blob_repair_iterator_ = iterator;
  }

  static uint64_t ComputeBlobGarbageCollectionCutoffFileNumber(
      const CompactionProxy* compaction);
  // Makes the iterator return TryAgain instead of writing a blob file when a
  // value of at least `min_blob_size` bytes needs blob-file output.
  // CompactionJob sets it when AllowBlobFileCreation() is false, so the
  // iterator has no blob file builder. Call it before the first SeekToFirst().
  void SetSstOnlyBlobOutputPolicy(uint64_t min_blob_size) {
    assert(blob_file_builder_ == nullptr);
    sst_only_min_blob_size_ = min_blob_size;
    check_large_values_ = true;
  }

  // Seek to the beginning of the compaction iterator output.
  //
  // REQUIRED: Call only once.
  void SeekToFirst();

  // Positions at the first output without extracting/relocating blobs yet.
  // CompactionJob uses this when an SST checkpoint may need to be persisted
  // before the current key is added to a blob file.
  void SeekToFirstWithoutPreparingOutput();

  // Produces the next record in the compaction.
  //
  // REQUIRED: SeekToFirst() has been called.
  void Next();

  // Advances without extracting/relocating blobs for the new current key.
  void NextWithoutPreparingOutput();

  // Completes output preparation once for the current key.
  void PrepareOutputIfNeeded();

  // Getters
  const Slice& key() const { return key_; }
  const Slice& value() const { return value_; }
  const Status& status() const { return status_; }
  const ParsedInternalKey& ikey() const { return ikey_; }
  inline bool Valid() const { return validity_info_.IsValid(); }
  const Slice& user_key() const {
    if (UNLIKELY(is_range_del_)) {
      return ikey_.user_key;
    }
    return current_user_key_;
  }
  const CompactionIterationStats& iter_stats() const { return iter_stats_; }
  bool HasNumInputEntryScanned() const { return input_.HasNumItered(); }

  // This method should only be used when `HasNumInputEntryScanned()` returns
  // true, unless `must_count_input_entries=true` was specified during iterator
  // creation (which ensures the count is always accurate).
  uint64_t NumInputEntryScanned() const { return input_.NumItered(); }

  // Returns true if the current valid key was already scanned/counted during
  // a lookahead operation in a previous iteration.
  //
  // REQUIRED: Valid() must be true
  bool IsCurrentKeyAlreadyScanned() const {
    assert(Valid());
    return at_next_ || merge_out_iter_.Valid();
  }

  // Returns true if an earlier input entry for the current valid user key was
  // consumed without being output.
  //
  // REQUIRED: Valid() must be true
  bool HasConsumedEarlierEntriesOfCurrentKey() const {
    assert(Valid());
    return has_consumed_earlier_entries_of_current_key_;
  }

  Status InputStatus() const { return input_.status(); }

  bool IsDeleteRangeSentinelKey() const { return is_range_del_; }

  bool HasFlattenedBlobIndex() const { return has_flattened_blob_index_; }

  // The decode of value() that FlattenBlobIfNeeded() made for the current
  // kTypeBlobIndex entry (after flattening, if it flattened), or nullptr if it
  // made none, for example without the indirection format.
  // CompactionOutputs::AddToOutput() uses it, so that it does not decode the
  // same value again.
  const BlobIndex* OutputBlobIndex() const {
    return has_output_blob_index_ ? &output_blob_index_ : nullptr;
  }

 private:
  // Processes the input stream to find the next output
  void NextFromInput();

  void NextImpl();

  // Do final preparations before presenting the output to the callee.
  void PrepareOutput();

  // Passes the output value to the blob file builder (if any), and replaces it
  // with the corresponding blob reference if it has been actually written to a
  // blob file (i.e. if it passed the value size check). Returns true if the
  // value got extracted to a blob file, false otherwise.
  bool ExtractLargeValueIfNeededImpl();

  // Fails the compaction with TryAgain when it may not create blob files
  // (sst_only_min_blob_size_ is set) and `value` would go to a blob file.
  // Returns true in that case. Such compactions are rare, so it is cold.
  ROCKSDB_COLD bool DeclineSstOnlyBlobOutput(const Slice& value);

  // Calls DeclineSstOnlyBlobOutput() for each column of entity_columns_ until
  // one declines. ExtractLargeColumnValuesIfNeeded() calls it only when the
  // policy is set, so the column loop there has no policy check.
  ROCKSDB_COLD void DeclineSstOnlyColumnOutput();

  // Calls DeclineSstOnlyBlobOutput() for each fetched blob value until one
  // declines. RelocateBlobValues() calls it only when the policy is set.
  ROCKSDB_COLD void DeclineSstOnlyFetchedBlobOutput(
      const std::vector<std::pair<size_t, PinnableSlice>>& fetched_blob_values);

  // Extracts large values as described above, and updates the internal key's
  // type to kTypeBlobIndex if the value got extracted. Should only be called
  // for regular values (kTypeValue).
  void ExtractLargeValueIfNeeded();

  // Extracts large column values from wide column entities to blob files.
  // For each column whose value size >= min_blob_size, the value is written
  // to a blob file and replaced with a blob index reference. Should only be
  // called for wide column entities (kTypeWideColumnEntity).
  void ExtractLargeColumnValuesIfNeeded();

  // Relocates valid blobs residing in the oldest blob files if garbage
  // collection is enabled. Relocated blobs are written to new blob files or
  // inlined in the LSM tree depending on the current settings (i.e.
  // enable_blob_files and min_blob_size). Should only be called for blob
  // references (kTypeBlobIndex).
  //
  // Note: the stacked BlobDB implementation's compaction filter based GC
  // algorithm is also called from here.
  void GarbageCollectBlobIfNeeded();

  // Flattening: rewrites the generation number of an indirect BlobIndex to its
  // route target when the pinned input Version has a route for that
  // generation number. The type follows the new generation number (see
  // BlobIndex::SetGenerationFileNumber()). The origin, the original offset,
  // the stored size and the compression type do not change, and no blob value
  // is read. These do not flatten: a remote compaction that
  // CompactionJob::AllowBlobIndexFlattening() does not allow, coarse L0 output
  // (see coarse_blob_output_), compactions with enable_blob_indirection off,
  // and input Versions without the indirection format. Once no SST uses the
  // old generation number, route retirement can delete its route. See the
  // relocation overview in db/blob/blob_relocation_manifest.h.
  //
  // TODO: flattening happens only when a compaction rewrites an SST for another
  // reason, so a cold SST can keep routes alive for a long time (Version
  // memory, MANIFEST snapshot size, one route lookup per read). A later change
  // could add a compaction reason (for example
  // CompactionReason::kBlobRouteFlattening) that marks the SSTs holding routed
  // generation numbers (the census knows them) for compaction when the route
  // count or route memory passes a limit, the way kForcedBlobGC marks files for
  // compaction-time blob GC. Such compactions add write work, so they must be
  // bounded.
  //
  // Call sites: PrepareOutput() flattens a plain value with
  // FlattenBlobIfNeeded(). GarbageCollectEntityBlobsIfNeeded() flattens a
  // wide-column entity: with FlattenEntityBlobIndexesIfNeeded() when blob GC
  // is off or no column needs GC, and through SerializeEntityAfterGC() (which
  // calls FlattenBlobIndexesIfNeeded() on the kept columns) after a GC
  // rewrite.
  //
  // FlattenBlobIndexIfNeeded() flattens one BlobIndex and returns true if it
  // changed it.
  bool FlattenBlobIndexIfNeeded(BlobIndex* blob_index);

  // Flattens value_ of a kTypeBlobIndex record. It is out of line, so that
  // PrepareOutput() stays small for compactions without the indirection format.
  ROCKSDB_NOINLINE void FlattenBlobIfNeeded();

  // Sets lost_blob_value_ when the current blob index or entity names a lost
  // relocation file. Other entry types hold no blob reference, so they always
  // pass. Returns false, with status_ set, on an error. Called only when
  // blob_value_loss_possible_. It is out of line, so that NextFromInput() stays
  // small for the usual case with no lost values.
  ROCKSDB_NOINLINE bool CheckBlobValueLoss();

  // Flattens the blob columns of the current wide-column entity, then
  // serializes the entity again if a column changed.
  void FlattenEntityBlobIndexesIfNeeded();

  // Flattens each BlobIndex in `blob_columns`. Returns true if any changed.
  bool FlattenBlobIndexesIfNeeded(
      std::vector<std::pair<size_t, BlobIndex>>* blob_columns);

  // Garbage collects blob references within wide column entities. For entities
  // that contain blob column references, this method checks if any of the
  // referenced blob files need garbage collection. If so, the blob values are
  // fetched and either relocated to new blob files or inlined based on
  // current settings. Should only be called for wide column entities
  // (kTypeWideColumnEntity) that have blob columns.
  void GarbageCollectEntityBlobsIfNeeded();

  // Helper for GarbageCollectEntityBlobsIfNeeded: Fetches blob values that need
  // garbage collection based on the cutoff file number.
  // Returns true if any blobs were fetched, false otherwise.
  // On error, sets status_ and returns false.
  bool FetchBlobsNeedingGC(
      const std::vector<WideColumn>& columns,
      const std::vector<std::pair<size_t, BlobIndex>>& blob_columns,
      std::vector<std::pair<size_t, PinnableSlice>>* fetched_blob_values);

  // Helper for GarbageCollectEntityBlobsIfNeeded: Relocates fetched blob
  // values to new blob files if blob_file_builder_ is available.
  // Returns the new blob column indices. On error, sets status_ and returns
  // empty.
  std::vector<std::pair<size_t, BlobIndex>> RelocateBlobValues(
      const std::vector<std::pair<size_t, PinnableSlice>>& fetched_blob_values);

  // Helper for GarbageCollectEntityBlobsIfNeeded: Serializes the entity after
  // garbage collection, combining original columns with fetched values and
  // new blob indices. On error, sets status_.
  void SerializeEntityAfterGC(
      const std::vector<WideColumn>& columns,
      const std::vector<std::pair<size_t, BlobIndex>>& original_blob_columns,
      const std::vector<std::pair<size_t, PinnableSlice>>& fetched_blob_values,
      const std::vector<std::pair<size_t, BlobIndex>>& new_blob_columns);

  // Invoke compaction filter if needed.
  // Return true on success, false on failures (e.g.: kIOError).
  bool InvokeFilterIfNeeded(bool* need_skip, Slice* skip_until,
                            bool merge_output);

  // Selects the next merge output to return. Returns false, with
  // merge_out_iter_ and this iterator !Valid(), when no merge output is
  // selected, including when the selection stops early for a shutdown or a
  // manual compaction pause.
  bool SelectMergeOutput(uint8_t valid_context);
  bool PrefilterUncombinedOutputs(uint8_t valid_context);
  bool ProcessDeletion(SequenceNumber prev_snapshot,
                       bool input_already_advanced);

  bool DeletionIsObsolete();

  Status OutputHasExternalBlobReferences(bool* has_external_refs) const;

  // Given a sequence number, return the sequence number of the
  // earliest snapshot that this sequence number is visible in.
  // The snapshots themselves are arranged in ascending order of
  // sequence numbers.
  // Employ a sequential search because the total number of
  // snapshots are typically small.
  inline SequenceNumber findEarliestVisibleSnapshot(
      SequenceNumber in, SequenceNumber* prev_snapshot);

  inline bool KeyCommitted(SequenceNumber sequence) {
    return snapshot_checker_ == nullptr ||
           snapshot_checker_->CheckInSnapshot(sequence, job_snapshot_) ==
               SnapshotCheckerResult::kInSnapshot;
  }

  bool DefinitelyInSnapshot(SequenceNumber seq, SequenceNumber snapshot);

  bool DefinitelyNotInSnapshot(SequenceNumber seq, SequenceNumber snapshot);

  // Extract user-defined timestamp from user key if possible and compare it
  // with *full_history_ts_low_ if applicable.
  inline void UpdateTimestampAndCompareWithFullHistoryLow() {
    if (!timestamp_size_) {
      return;
    }
    Slice ts = ExtractTimestampFromUserKey(ikey_.user_key, timestamp_size_);
    curr_ts_.assign(ts.data(), ts.size());
    if (full_history_ts_low_) {
      cmp_with_history_ts_low_ =
          cmp_->CompareTimestamp(ts, *full_history_ts_low_);
    }
  }

  static std::unique_ptr<BlobFetcher> CreateBlobFetcherIfNeeded(
      const CompactionProxy* compaction, const Version* input_version,
      Env::IOActivity blob_read_io_activity);
  static std::unique_ptr<PrefetchBufferCollection>
  CreatePrefetchBufferCollectionIfNeeded(const CompactionProxy* compaction);

  SequenceIterWrapper input_;
  const MissingBlobRepairIterator* missing_blob_repair_iterator_ = nullptr;
  const Comparator* cmp_;
  MergeHelper* merge_helper_;
  const std::vector<SequenceNumber>* snapshots_;
  // List of snapshots released during compaction.
  // findEarliestVisibleSnapshot() find them out from return of
  // snapshot_checker, and make sure they will not be returned as
  // earliest visible snapshot of an older value.
  // See WritePreparedTransactionTest::ReleaseSnapshotDuringCompaction3.
  std::unordered_set<SequenceNumber> released_snapshots_;
  const SequenceNumber earliest_write_conflict_snapshot_;
  const SequenceNumber job_snapshot_;
  const SnapshotChecker* const snapshot_checker_;
  Env* env_;
  SystemClock* clock_;
  const bool report_detailed_time_;
  // True when a value may need a blob file: the compaction has a blob file
  // builder, or the SST-only blob output policy is set (see
  // SetSstOnlyBlobOutputPolicy()). The two never exist together. The per-key
  // paths test this bool first, in place of the builder pointer. Without the
  // policy, it is true exactly when the builder exists, so a compaction
  // without a builder runs only this one test, as it would test the pointer.
  bool check_large_values_;
  CompactionRangeDelAggregator* range_del_agg_;
  BlobFileBuilder* blob_file_builder_;
  std::unique_ptr<CompactionProxy> compaction_;
  const CompactionFilter* compaction_filter_;
  const CompactionFilter::MergeOrder merge_order_;
  const bool filter_supports_v4_;
  const std::atomic<bool>* shutting_down_;
  const std::atomic<bool>& manual_compaction_canceled_;
  const bool bottommost_level_;
  const bool visible_at_tip_;
  const SequenceNumber earliest_snapshot_;

  std::shared_ptr<Logger> info_log_;

  const bool allow_data_in_errors_;

  const bool enforce_single_del_contracts_;

  // Comes from comparator.
  const size_t timestamp_size_;

  // Lower bound timestamp to retain full history in terms of user-defined
  // timestamp. If a key's timestamp is older than full_history_ts_low_, then
  // the key *may* be eligible for garbage collection (GC). The skipping logic
  // is in `NextFromInput()` and `PrepareOutput()`.
  // If nullptr, NO GC will be performed and all history will be preserved.
  const std::string* const full_history_ts_low_;

  // State
  //
  enum ValidContext : uint8_t {
    kMerge1 = 0,
    kMerge2 = 1,
    kParseKeyError = 2,
    kCurrentKeyUncommitted = 3,
    kKeepSDAndClearPut = 4,
    kKeepTsHistory = 5,
    kKeepSDForConflictCheck = 6,
    kKeepSDForSnapshot = 7,
    kKeepSD = 8,
    kKeepDel = 9,
    kNewUserKey = 10,
    kRangeDeletion = 11,
    kSwapPreferredSeqno = 12,
  };

  struct ValidityInfo {
    inline bool IsValid() const { return rep & 1; }
    ValidContext GetContext() const {
      return static_cast<ValidContext>(rep >> 1);
    }
    inline void SetValid(uint8_t ctx) { rep = (ctx << 1) | 1; }
    inline void Invalidate() { rep = 0; }

    uint8_t rep{0};
  } validity_info_;

  // Points to a copy of the current compaction iterator output (current_key_)
  // if valid.
  Slice key_;
  // Points to the value in the underlying iterator that corresponds to the
  // current output.
  Slice value_;
  // The status is OK unless compaction iterator encounters a merge operand
  // while not having a merge operator defined.
  Status status_;
  // Stores the user key, sequence number and type of the current compaction
  // iterator output (or current key in the underlying iterator during
  // NextFromInput()).
  ParsedInternalKey ikey_;

  // Stores whether current_user_key_ is valid. If so, current_user_key_
  // stores the user key of the last key seen by the iterator.
  // If false, treat the next key to read as a new user key.
  bool has_current_user_key_ = false;
  // If false, the iterator holds a copy of the current compaction iterator
  // output (or current key in the underlying iterator during NextFromInput()).
  bool at_next_ = false;
  // Whether an earlier input entry of the current user key was not output.
  bool has_consumed_earlier_entries_of_current_key_ = false;

  // A copy of the current internal key.
  IterKey current_key_;
  Slice current_user_key_;
  std::string curr_ts_;
  SequenceNumber current_user_key_sequence_;
  SequenceNumber current_user_key_snapshot_;

  // True if the iterator has already returned a record for the current key.
  bool has_outputted_key_ = false;

  // Truncate the value of the next key and output it without applying any
  // compaction rules. This is an optimization for outputting a put after
  // a single delete. See more in `NextFromInput()` under Optimization 3.
  bool clear_and_output_next_key_ = false;

  MergeOutputIterator merge_out_iter_;
  // Merge-before-filter decisions for the current batch of uncombined
  // operands. They are made before any operand is output, so
  // kRemoveAndSkipUntil drops the whole batch, as in the legacy order.
  struct UncombinedDecision {
    bool keep = true;
    bool changed = false;
    std::string value;
  };
  std::vector<UncombinedDecision> uncombined_decisions_;
  size_t uncombined_index_ = 0;
  bool uncombined_prefiltered_ = false;
  Status merge_until_status_;
  // PinnedIteratorsManager used to pin input_ Iterator blocks while reading
  // merge operands and then releasing them after consuming them.
  PinnedIteratorsManager pinned_iters_mgr_;

  uint64_t blob_garbage_collection_cutoff_file_number_;

  std::unique_ptr<BlobFetcher> blob_fetcher_;
  std::unique_ptr<PrefetchBufferCollection> prefetch_buffers_;

  std::string blob_index_;
  // See OutputBlobIndex(). Cleared when the iterator moves and at the start of
  // PrepareOutput(), so it never describes an earlier entry.
  BlobIndex output_blob_index_;
  bool has_output_blob_index_ = false;

  // False for BuildTable() (flush, WAL recovery and RepairDB), for
  // FlushJob::MemPurge(), and for a remote compaction, unless it is a
  // feature-aware job whose column family has enable_blob_indirection on (see
  // CompactionJob::AllowBlobIndexFlattening()).
  const bool allow_blob_index_flattening_;

  // True when the compaction writes coarse L0 output: L0 output without exact
  // reference metadata (see Compaction::CollectExactBlobReferences()). Such
  // output keeps compaction-time blob GC for indirect values: when that GC is
  // on, it rewrites the values in the oldest blob files (see
  // blob_garbage_collection_age_cutoff). It does not flatten. A coarse SST has
  // no reference list, so the census cannot see which relocation file a
  // flattened reference in it would use. Its coarse frontier (the oldest
  // indirect-origin file number a coarse SST may reference) protects only
  // unflattened references, whose generation number is an indirect origin
  // (indirect blob GC skips such files, see
  // VersionStorageInfo::IsCoarseIndirectOriginBlobPinned(); route retirement
  // skips such routes, see BlobGcCandidateHeap::IsCoarsePinnedGeneration()).
  // The constructor computes it once, outside the DB mutex, so the iterator
  // does not scan the input SSTs for every value.
  const bool coarse_blob_output_;
  bool has_flattened_blob_index_ = false;
  // Fast paths for FlattenBlobIndexIfNeeded(), which runs for every indirect
  // value. The input Version is fixed for the whole compaction, so its routes
  // never change, and a cached answer cannot go stale.
  // - input_route_state_: whether the input Version has any route. It is
  //   read once, at the first indirect value. With no route, no lookup runs.
  // - last_route_generation_ and last_route_target_: the last generation that
  //   was looked up, and its route target (kInvalidBlobFileNumber when it has
  //   no route). Consecutive keys usually share a generation, so most values
  //   skip the lookup. A file number is never kInvalidBlobFileNumber (0), so
  //   the initial value matches no generation.
  enum class InputRouteState : uint8_t { kUnknown, kNoRoutes, kHasRoutes };
  InputRouteState input_route_state_ = InputRouteState::kUnknown;
  uint64_t last_route_generation_ = kInvalidBlobFileNumber;
  uint64_t last_route_target_ = kInvalidBlobFileNumber;
  PinnableSlice blob_value_;
  std::string compaction_filter_value_;
  InternalKey compaction_filter_skip_until_;
  // Buffer for storing rewritten entity with blob references after
  // extracting large column values to blob files.
  std::string rewritten_entity_;
  // Cached deserialized columns for the current wide-column entity, reused
  // across iterations to avoid per-key heap allocations. This is the full
  // sorted column set. For blob-backed columns, value() initially contains the
  // serialized BlobIndex bytes from the entity.
  std::vector<WideColumn> entity_columns_;
  // Side list for the blob-backed subset of entity_columns_. Each pair is
  // (column_index_in_entity_columns_, decoded_blob_index), so callers can tell
  // which entries in entity_columns_ are blob references without reparsing.
  std::vector<std::pair<size_t, BlobIndex>> entity_blob_columns_;
  // Temporary Slice-based view over entity_columns_ used when reserializing an
  // entity after blob extraction, to avoid copying names/values into strings.
  WideColumns entity_wide_columns_;
  // Reusable storage for existing_columns in InvokeFilterIfNeeded,
  // avoiding per-key heap allocations.
  WideColumns filter_existing_columns_;
  // Reusable blob resolver for compaction filter, avoiding per-key heap
  // allocation. Init() is called once; Reset() is called per entity.
  CompactionBlobResolver blob_resolver_;
  // True when entity_columns_/entity_blob_columns_ already describe the
  // current input record (e.g., because InvokeFilterIfNeeded() deserialized
  // it) and PrepareOutput() can skip redundant work. Reset for each candidate
  // input record and whenever the filter rewrites the entity value.
  bool entity_deserialized_{false};
  bool output_prepared_{false};
  // A lost value is treated as deleted, but the iterator does not write a
  // Delete. The record keeps its Put type and its reference, so SingleDelete
  // and conflict checks still work. Only the normal rules drop it: a newer
  // version of the key in the same snapshot stripe, a covering range
  // tombstone, or a SingleDelete that pairs with it. In a
  // CompactionJob run this stays false: when the input Version marks a file
  // lost, CompactionJob puts a MissingBlobRepairIterator in front of this
  // iterator, which turns lost references into deletions first. It is for
  // other users that set a blob fetcher without that iterator (BuildTable()
  // for flush and recovery). There, its effect is that the compaction filter
  // does not run on a lost blob index or on an entity whose blob columns are
  // all lost, so the filter does not read the lost file for them and the flush
  // does not fail. An entity with only some lost blob columns still reaches
  // the filter, and a filter that reads its columns reads the lost one too. A
  // flush meets a lost value only when a blob index or blob column was written
  // directly into the memtable.
  bool lost_blob_value_{false};
  // Fixed for one compaction or flush, so the per-key paths read these bools
  // instead of a virtual call. blob_value_loss_possible_: the blob fetcher's
  // Version marks relocation files lost (set in the constructor and in
  // SetBlobFetcher(), which flush calls after construction).
  // input_has_blob_indirection_format_: the input Version has the blob
  // indirection format, so a blob index may need flattening.
  bool blob_value_loss_possible_ = false;
  bool input_has_blob_indirection_format_ = false;
  // "level_ptrs" holds indices that remember which file of an associated
  // level we were last checking during the last call to compaction->
  // KeyNotExistsBeyondOutputLevel(). This allows future calls to the function
  // to pick off where it left off since each subcompaction's key range is
  // increasing so a later call to the function must be looking for a key that
  // is in or beyond the last file checked during the previous call
  std::vector<size_t> level_ptrs_;
  CompactionIterationStats iter_stats_;

  // Used to avoid purging uncommitted values. The application can specify
  // uncommitted values by providing a SnapshotChecker object.
  bool current_key_committed_;

  // Saved result of ucmp->CompareTimestamp(current_ts_, *full_history_ts_low_)
  int cmp_with_history_ts_low_;

  const int level_;

  // True if the previous internal key (same user key)'s sequence number has
  // just been zeroed out during bottommost compaction.
  bool last_key_seq_zeroed_{false};

  // Who uses it: the swap of a kTypeValuePreferredSeqno entry (a TimedPut) to
  // its preferred seqno in NextFromInput(), in a compaction that is not
  // bottommost. The swap is skipped for user keys inside these ranges.
  //
  // Why: an atomic compaction unit is a run of adjacent files of one level
  // that a later compaction must read together (see
  // Compaction::PopulateWithAtomicBoundaries()). The LevelIterator of a
  // non-L0 input level truncates the range tombstones of a file at the bounds
  // of its whole unit, and adds them to range_del_agg_ only when it opens that
  // file. So a tombstone in a later file of a unit can cover a key in an
  // earlier file, or a key from another input level, after the swap, while
  // the swap's tombstone check does not see it yet. See
  // BuildMultiFileUnitRanges() for an example.
  //
  // What: the user-key ranges of the units with two or more files, over all
  // non-L0 input levels, merged into disjoint ranges and sorted with cmp_.
  // They are built on the first entry that needs them, so a compaction
  // without such entries does not build them. The ranges also cover keys in
  // the last file of a unit, where the swap would be safe. An entry whose swap
  // is skipped keeps its own seqno and type until a later compaction swaps it.
  //
  // Temporary fix: this list is a narrow, temporary fix for the swap only. It
  // also skips some swaps that are safe. Two alternatives can replace it:
  // 1. Load every range tombstone of a unit when the LevelIterator opens the
  //    first file of that unit. This fixes the root cause: every reader of
  //    range_del_agg_ then sees the full coverage of the unit, and this list
  //    is not needed. The cost is that table readers open earlier.
  // 2. Keep the check, but make IsInMultiFileUnit() binary-search each
  //    level's Compaction::boundaries() directly, instead of keeping a merged
  //    copy here. This is less code with the same behavior.
  std::vector<std::pair<std::string, std::string>> multi_file_unit_ranges_;
  bool multi_file_unit_ranges_built_{false};
  void BuildMultiFileUnitRanges();
  bool IsInMultiFileUnit(const Slice& user_key);

  // Max seqno that can be zeroed out at last level (various reasons)
  const SequenceNumber preserve_seqno_after_ = kMaxSequenceNumber;

  // The minimum value size of the SST-only blob output policy. It is set only
  // when the compaction may not create blob files. The per-key paths read it
  // only in cold code, so it stays away from the hot members.
  std::optional<uint64_t> sst_only_min_blob_size_;

  void AdvanceInputIter() { input_.Next(); }

  // Advances past an input entry that will not be emitted as output.
  void AdvanceInputIterWithoutOutput() {
    has_consumed_earlier_entries_of_current_key_ = true;
    input_.Next();
  }

  void SkipUntil(const Slice& skip_until) {
    has_consumed_earlier_entries_of_current_key_ = true;
    input_.Seek(skip_until);
  }

  bool IsShuttingDown() {
    // This is a best-effort facility, so memory_order_relaxed is sufficient.
    return shutting_down_ && shutting_down_->load(std::memory_order_relaxed);
  }

  bool IsPausingManualCompaction() {
    // This is a best-effort facility, so memory_order_relaxed is sufficient.
    return manual_compaction_canceled_.load(std::memory_order_relaxed);
  }

  // Stores whether the current compaction iterator output
  // is a range tombstone start key.
  bool is_range_del_{false};
};

inline bool CompactionIterator::DefinitelyInSnapshot(SequenceNumber seq,
                                                     SequenceNumber snapshot) {
  return DataIsDefinitelyInSnapshot(seq, snapshot, snapshot_checker_);
}

inline bool CompactionIterator::DefinitelyNotInSnapshot(
    SequenceNumber seq, SequenceNumber snapshot) {
  return DataIsDefinitelyNotInSnapshot(seq, snapshot, snapshot_checker_);
}

}  // namespace ROCKSDB_NAMESPACE
