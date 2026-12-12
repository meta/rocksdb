// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
// Copyright (c) 2013 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "rocksdb/configurable.h"
#include "rocksdb/customizable.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/types.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {

class SliceTransform;

// Interface for lazily resolving blob values within wide-column entities.
// This allows compaction filters to access blob column values on-demand,
// avoiding unnecessary I/O for blob columns that the filter doesn't need.
//
// Usage in CompactionFilter::FilterV4():
//   if (blob_resolver != nullptr) {
//     if (blob_resolver->IsBlobColumn(0)) {
//       Slice resolved_value;
//       Status s = blob_resolver->ResolveColumn(0, &resolved_value);
//       if (!s.ok()) { /* handle error */ }
//       // Use resolved_value...
//     }
//   }
//
// Thread safety: A resolver instance is used by a single thread (the
// compaction thread). All resolved values remain valid until FilterV4
// returns. Multiple columns can be resolved and their values compared
// without copying.
class WideColumnBlobResolver {
 public:
  virtual ~WideColumnBlobResolver() = default;

  // Resolve the value for the column at the given index.
  // Returns OK on success, with resolved_value pointing to the data.
  // The resolved_value remains valid until FilterV4 returns.
  //
  // For blob columns: fetches the blob value from the blob file.
  // For non-blob (inline) columns: returns the inline value directly.
  //
  // Returns an error status if:
  // - column_index is out of bounds
  // - I/O error occurred while fetching the blob
  //
  // If ResolveColumn fails, the compaction filter should stop processing the
  // current entry and return kKeep to avoid applying a partial decision.
  // RocksDB will fail the compaction after FilterV4() returns so the resolver
  // error is surfaced without silently keeping the entry.
  virtual Status ResolveColumn(size_t column_index, Slice* resolved_value) = 0;

  // Resolve multiple columns in the order provided by `column_indices`.
  // The returned slices remain valid until FilterV4 returns.
  //
  // The default implementation calls ResolveColumn() repeatedly. Resolver
  // implementations may override this to batch or optimize I/O in the future.
  virtual Status ResolveColumns(const std::vector<size_t>& column_indices,
                                std::vector<Slice>* resolved_values) {
    assert(resolved_values != nullptr);

    resolved_values->clear();
    resolved_values->reserve(column_indices.size());

    for (size_t column_index : column_indices) {
      Slice resolved_value;
      Status s = ResolveColumn(column_index, &resolved_value);
      if (!s.ok()) {
        resolved_values->clear();
        return s;
      }
      resolved_values->push_back(resolved_value);
    }

    return Status::OK();
  }

  // Check if the column at the given index is a blob reference (vs inline).
  // Returns false if column_index is out of bounds.
  virtual bool IsBlobColumn(size_t column_index) const = 0;

  // Returns the total number of columns in the entity.
  virtual size_t NumColumns() const = 0;
};

// CompactionFilter allows an application to modify/delete a key-value during
// table file creation.
//
// Some general notes:
//
// * RocksDB snapshots do not guarantee to preserve the state of the DB in the
// presence of CompactionFilter. Data seen from a snapshot might disappear after
// a table file created with a `CompactionFilter` is installed. If you use
// snapshots, think twice about whether you want to use `CompactionFilter` and
// whether you are using it in a safe way.
//
// * If multithreaded compaction is being used *and* a single CompactionFilter
// instance was supplied via Options::compaction_filter, CompactionFilter
// methods may be called from different threads concurrently.  The application
// must ensure that such calls are thread-safe. If the CompactionFilter was
// created by a factory, then it will only ever be used by a single thread that
// is doing the table file creation, and this call does not need to be
// thread-safe.  However, multiple filters may be in existence and operating
// concurrently.
//
// * The key passed to the filtering methods includes the timestamp if
// user-defined timestamps are enabled.
//
// * Exceptions MUST NOT propagate out of overridden functions into RocksDB,
// because RocksDB is not exception-safe. This could cause undefined behavior
// including data loss, unreported corruption, deadlocks, and more.
class CompactionFilter : public Customizable {
 public:
  // Determines how the compaction filter interacts with the merge operator
  // during compaction.
  enum class MergeOrder {
    // (Default) Merge operands are offered to the filter individually before
    // the merge operator combines them. Results of merging are not offered
    // to the filter in the same compaction.
    kFilterBeforeMerge,
    // The merge operator runs first and the filter sees its results.
    // Merging only combines a key's entries that are among the inputs of the
    // current compaction (and not across snapshot boundaries); data in files
    // outside the compaction is not visible to the merge or the filter. So:
    // * If the inputs include the key's base (a Put or a tombstone), or the
    //   compaction is bottommost and no older entries for the key remain,
    //   the full merge result is offered as kValue or kWideColumnEntity.
    // * Otherwise, the key's operands in the inputs are offered as
    //   kMergeOperand: combined into one by PartialMergeMulti when possible,
    //   or individually if partial merge declines or there is only one.
    //   The base and any older operands outside the compaction are not seen.
    // Results changed by the filter are not merged again in the same
    // compaction. Only applies to compaction (not flush or recovery).
    // Filters that implement only FilterV2 or FilterV3 also work.
    kMergeBeforeFilter,
  };

  // Returns the merge order this filter requires. Must return the same value
  // for the lifetime of the filter. Can be called concurrently and without
  // the DB mutex, so it must be cheap, must not block, and must not call
  // into the DB.
  //
  // Notes on kMergeBeforeFilter:
  // * A merge result is offered to the filter only if none of its operands
  //   is visible to any snapshot. Plain values are still offered regardless
  //   of snapshots, as with kFilterBeforeMerge.
  // * kPurge on a value or entity is treated as kRemove (ordinary Delete),
  //   because SingleDelete is incompatible with Merge history. Do not use
  //   SingleDelete on affected keys, even after switching back to
  //   kFilterBeforeMerge.
  // * kPurge and kChangeWideColumnEntity are not supported for kMergeOperand
  //   and fail the compaction.
  // * How operands are grouped into partial results can differ between
  //   compactions, and SST files keep no record of earlier groupings, so
  //   filter decisions must be correct for any grouping.
  // * Not supported with user-defined timestamps, WritePrepared or
  //   WriteUnprepared transactions (SnapshotChecker), or stacked BlobDB.
  //   DB open and column family creation reject these configurations.
  // * Filter wrappers must forward this value from the wrapped filter.
  virtual MergeOrder GetMergeOrder() const {
    return MergeOrder::kFilterBeforeMerge;
  }

  // Output placement by user key (EXPERIMENTAL)
  //
  // Background: with last_level_temperature, the last level of the LSM tree
  // can live on cheaper, slower storage. Some applications know from the user
  // key alone which keys are hot (read often). Output placement by user key
  // lets such an application keep hot keys out of the last level, on the
  // level above it (the "proximal level", num_levels - 2), without using
  // preclude_last_level_data_seconds or write-time tracking.
  //
  // How it works: when a universal compaction writes to the last level, it
  // calls GetOutputDecision() once for each user key that it writes, unless
  // placement is off for that compaction (see the limits below and
  // CompactionFilterFactory::GetOutputPlacementMode()). A key goes to the
  // proximal level when the decision is kProximalLevel and the key is inside
  // the key range that the compaction reserved for proximal output. All
  // other keys go to the last level. All entries of one user key in a
  // compaction (values, deletions, merge results) go to the same level.
  //
  // Limits of the placement:
  // * A compaction reserves the proximal key range only where writing to the
  //   proximal level cannot overlap proximal files that are not part of the
  //   compaction. Hot keys outside that range stay on the last level until a
  //   later compaction covers them.
  // * When any input file of a compaction has a range deletion, the whole
  //   compaction writes every key to the last level, including hot keys read
  //   from the proximal level. Range deletions are not split between levels
  //   by user key. The rule also applies to a range tombstone that a
  //   last-level file keeps for an old snapshot, to range tombstones that
  //   scans create with min_tombstones_for_range_conversion, and to ingested
  //   files that hold range deletions. So workloads that use DeleteRange
  //   often or keep old snapshots get little placement.
  // * When any input file of a compaction references blob files, the whole
  //   compaction writes every key to the last level, because only the
  //   last-level output counts blob garbage. Such references remain from an
  //   earlier enable_blob_files = true setup, until blob garbage collection
  //   (enable_blob_garbage_collection = true) or deletions remove them. A
  //   manual compaction with CompactRangeOptions::skip_missing_blob_files =
  //   true also writes every key to the last level.
  // * Flush and compactions that do not write to the last level do not call
  //   GetOutputDecision().
  // * A compaction whose inputs are all on the last level, while the
  //   proximal level has files, has no proximal level. It writes every key
  //   to the last level and does not call GetOutputDecision(). Placement by
  //   age has the same rule.
  // * External file ingestion has no placement promise.
  // * While a compaction to the last level runs, other jobs cannot write into
  //   its reserved proximal key range. An overlapping compaction of newer
  //   sorted runs is not picked, and an overlapping ingested file goes to L0
  //   (or fails with fail_if_not_bottommost_level). With more than one
  //   compaction thread, this can delay the merge of newer runs. Placement by
  //   age (preclude_last_level_data_seconds > 0) has the same rule.
  // * With read_triggered_compaction_threshold > 0, a read-triggered
  //   compaction of a proximal level file writes its hot keys back to the
  //   proximal level. If a snapshot keeps deletions or merge operands of
  //   those keys, the new file can be picked again after more reads, and
  //   each round rewrites the file and the last-level files that overlap it.
  //   Placement by age (preclude_last_level_data_seconds > 0) has the same
  //   repeat while a snapshot is held.
  // * With a table properties collector that marks files for compaction
  //   (NeedCompact()), the proximal level file that a compaction writes can
  //   be marked and picked again. The compaction then repeats with no new
  //   writes as long as the new file meets the collector's condition, and
  //   each round rewrites the file and the last-level files that overlap it.
  //   With CompactOnDeletionCollector, this happens while a snapshot keeps
  //   deletions of hot keys. Placement by age
  //   (preclude_last_level_data_seconds > 0) has the same repeat until the
  //   entries age out or, for entries that a snapshot keeps, until the
  //   snapshot is released.
  // * When the data has both hot and cold keys, this mode keeps two sorted
  //   runs, the proximal level and the last level, even when there is no
  //   backlog. Universal compaction picks a size-based compaction (by the size
  //   amplification, size ratio or sorted run number rule) only when the number
  //   of sorted runs reaches level0_file_num_compaction_trigger. Its sorted run
  //   number rule merges runs only above a run limit: that trigger with the
  //   default max_read_amp, otherwise max_read_amp (or the limit that RocksDB
  //   derives when max_read_amp = 0, which can be lower than the trigger). So
  //   when no size-based compaction is picked, the number of sorted runs can
  //   stay at the larger of the run limit and
  //   level0_file_num_compaction_trigger - 1, and in this mode it never drops
  //   below 2. Set level0_slowdown_writes_trigger and
  //   level0_stop_writes_trigger to at least 3 and greater than both
  //   level0_file_num_compaction_trigger and the run limit, with some margin.
  //   The margin is needed because some runs are not merged: runs that a
  //   running compaction holds, and a run that has a file with a standalone
  //   range deletion that is marked for compaction. These runs can push the
  //   number of sorted runs higher. With lower values and automatic compactions
  //   on, writes to the whole DB can slow down or stop with no size-based
  //   compaction to end it. A periodic compaction (periodic_compaction_seconds,
  //   30 days by default for universal compaction with block-based tables) can
  //   end it when both triggers are at least 3, because it leaves two runs.
  //   With periodic compaction off, or with a trigger below 3, it lasts until
  //   both triggers are raised, for example with SetOptions(). Universal
  //   compaction without placement has the same limit when no size-based
  //   compaction is picked, and placement by age
  //   (preclude_last_level_data_seconds > 0) has it while the hot data is
  //   young. This mode reaches it in more layouts, because it keeps two runs.
  // * With level0_file_num_compaction_trigger = 2 (and the default
  //   max_read_amp), the size ratio and sorted run number rules merge new L0
  //   files with each other or into the proximal run. They do not write to
  //   the last level while the proximal run is larger than the newer sorted
  //   runs together by more than compaction_options_universal.size_ratio
  //   percent. A compaction runs after each flush, so the newer sorted runs
  //   stay at about one L0 file and hot data larger than that blocks the
  //   last level. With compaction_options_universal.max_merge_width = 2,
  //   they never write to the last level while the proximal level has files.
  //   New keys, hot or cold, then stay on the proximal level until a
  //   periodic, manual, delete-triggered or read-triggered compaction. So set
  //   level0_file_num_compaction_trigger and
  //   compaction_options_universal.max_merge_width to 3 or more in this mode.
  // * New cold keys also stay on the levels above the last level until a
  //   compaction that includes the last run moves them down. So plan the
  //   storage of those levels for new cold keys too, not only for hot keys.
  //   Together, those levels can hold up to about twice the size of the last
  //   run (an estimate from the size ratio rule).
  // * Proximal level files that a compaction to the last level writes use
  //   that compaction's output compression, the same as its last level files
  //   (bottommost_compression when set, otherwise the last level's entry in
  //   compression_per_level, or compression when that list is empty). So hot
  //   keys get the last level's compression, which can be slower to read.
  //   Placement by age (preclude_last_level_data_seconds > 0) does the same.
  //
  // Changes to universal compaction in this mode:
  // * Trivial moves into the last level are disabled, because a moved file
  //   would keep its hot keys on the last level.
  // * The last sorted run is left out of the size amplification check, as
  //   with preclude_last_level_data_seconds > 0. Otherwise hot data larger
  //   than max_size_amplification_percent of the cold data would trigger a
  //   full compaction again and again.
  // * The size ratio and sorted run number rules of universal compaction do
  //   not pick a compaction of only the proximal sorted run and the last
  //   sorted run, because it would split the keys into the same two runs
  //   again. Cold keys that a compaction wrote to the proximal level move to
  //   the last level only with a compaction that also includes a newer sorted
  //   run, a periodic compaction, a manual compaction, a delete-triggered
  //   compaction or a read-triggered compaction. With periodic compaction
  //   off, they can stay on the proximal level until one of the others runs.
  // * With a compaction service configured, a compaction runs locally when it
  //   has a proximal level. These are most compactions into the last level,
  //   including every full compaction. A compaction with a proximal level also
  //   runs locally when an input has a range deletion or references blob files,
  //   and then it writes every key to the last level. Remote workers do not
  //   place output by user key. Other compactions of the column family can
  //   still run remotely. Compaction service workers must use a compaction
  //   filter or factory with the same output placement mode as the primary. A
  //   worker whose filter or factory reports kByUserKey declines every job into
  //   the last level for which its own options give a proximal level, also a
  //   job from a primary without placement, so the primary runs that job
  //   locally.
  //
  // Requirements. DB open, column family creation and SetOptions() return
  // NotSupported in this mode when the column family uses any of these:
  // * preclude_last_level_data_seconds > 0. Placement by age and by key
  //   would need a combined rule.
  // * Leveled or FIFO compaction. The mode is designed and tested only for
  //   universal compaction, and its picker changes are universal only.
  // * compaction_options_universal.incremental = true. Incremental size
  //   amplification compacts proximal files into the last level without the
  //   newer sorted runs, so it would rewrite the same files again and again.
  // * num_levels < 3. The proximal level would be L0 or would not exist,
  //   and placement never uses L0 as the proximal level.
  // * allow_ingest_behind or cf_allow_ingest_behind. The last level is then
  //   reserved for ingested files, so compactions never write to it.
  // * enable_blob_files. Only the last-level output writes blob files and
  //   counts blob garbage.
  // * User-defined timestamps. The user key that a compaction passes then
  //   includes the timestamp, so the entries of one key could get separate
  //   decisions.
  // They return InvalidArgument when the compaction filter and the factory
  // report different modes, or when no compaction filter is set, the factory
  // reports kByUserKey, and its ShouldFilterTableFileCreation(kCompaction)
  // returns false.
  enum class OutputPlacementMode {
    // (Default) RocksDB does not call GetOutputDecision().
    kDefault,
    // RocksDB places compaction output by user key as described above.
    kByUserKey,
  };

  // The output level that GetOutputDecision() chooses for a user key.
  enum class OutputPlacement {
    // The normal output level of the compaction (the last level).
    kDefault,
    // The proximal level, when the key is inside the reserved key range.
    kProximalLevel,
  };

  // Decisions about where and how one user key is written by a compaction.
  // GetOutputDecision() fills all fields in one call, so the filter parses
  // each key only once. Each field has a default value that keeps the normal
  // behavior.
  struct OutputDecision {
    OutputPlacement placement = OutputPlacement::kDefault;
  };

  // Returns the output placement mode of this filter. Must return the same
  // value for the lifetime of the filter. Can be called concurrently, with or
  // without the DB mutex, so it must be cheap, must not block, and must not
  // call into the DB. Filter wrappers should forward this value and
  // GetOutputDecision() to the wrapped filter to keep placement on. Wrappers
  // that do not forward these methods, for example the DBWithTTL and legacy
  // stacked BlobDB filters, turn placement off. With DBWithTTL, a column
  // family that sets both a compaction filter and a factory in kByUserKey
  // fails DB open with a mode mismatch, because only the filter is wrapped.
  virtual OutputPlacementMode GetOutputPlacementMode() const {
    return OutputPlacementMode::kDefault;
  }

  // Sets the output decisions for `user_key` in `*decision`. RocksDB calls it
  // only in OutputPlacementMode::kByUserKey, before it writes the first entry
  // of the key, with every field of `*decision` at its default value. Leaving
  // a field unchanged keeps its default.
  //
  // The decision should depend only on `user_key`. If the answer for a key
  // changes, the key moves when a later compaction to the last level
  // rewrites it. A filter given in `compaction_filter` (not created
  // by a factory) can be called from several threads at the same time, so
  // this method must be thread-safe. A filter created by a factory is used by
  // one thread only. It may reuse what it learned from a key in FilterV2,
  // FilterV3 or FilterV4, but it must first check that the cached key equals
  // `user_key`, because those methods are not called for every key (for
  // example, not for deletions or merge results).
  virtual void GetOutputDecision(const Slice& /*user_key*/,
                                 OutputDecision* /*decision*/) const {}

  // Value type of the key-value passed to the compaction filter's
  // FilterV2/V3/V4 methods.
  enum ValueType {
    // Plain key-value
    kValue,
    // Merge operand
    kMergeOperand,
    // Used internally by the old stacked BlobDB implementation; this value type
    // is never passed to application code. Note that when using the new
    // integrated BlobDB, values stored separately as blobs are retrieved and
    // presented to FilterV2/V3/V4 with the type kValue above.
    kBlobIndex,
    // Wide-column entity
    kWideColumnEntity,
  };

  // Potential decisions that can be returned by the compaction filter's
  // FilterV2/V3/V4 and FilterBlobByKey methods. See decision-specific caveats
  // and constraints below.
  enum class Decision {
    // Keep the current key-value as-is.
    kKeep,

    // Remove the current key-value. Note that the semantics of removal are
    // dependent on the value type. If the current key-value is a plain
    // key-value or a wide-column entity, it is converted to a tombstone
    // (Delete), resulting in the deletion of any earlier versions of the key.
    // If it is a merge operand, it is simply dropped. Note: if you are using
    // a TransactionDB, it is not recommended to filter out merge operands.
    // If a Merge operation is filtered out, TransactionDB may not realize there
    // is a write conflict and may allow a Transaction that should have failed
    // to Commit. Instead, it is better to implement any Merge filtering inside
    // the MergeOperator.
    kRemove,

    // Change the value of the current key-value. If the current key-value is a
    // plain key-value or a merge operand, its value is updated but its value
    // type remains the same. If the current key-value is a wide-column entity,
    // it is converted to a plain key-value with the new value specified.
    kChangeValue,

    // Remove all key-values with key in [key, *skip_until). This range of keys
    // will be skipped in a way that potentially avoids some IO operations
    // compared to removing the keys one by one. Note that removal in this case
    // means dropping the key-value regardless of value type; in other words, in
    // contrast with kRemove, plain values and entities are not converted to
    // tombstones.
    //
    // *skip_until <= key is treated the same as Decision::kKeep (since the
    // range [key, *skip_until) is empty).
    //
    // Caveats:
    // * The keys are skipped even if there are snapshots containing them,
    //   i.e. values removed by kRemoveAndSkipUntil can disappear from a
    //   snapshot - beware if you're using TransactionDB or DB::GetSnapshot().
    // * If value for a key was overwritten or merged into (multiple Put()s
    //   or Merge()s), and `CompactionFilter` skips this key with
    //   kRemoveAndSkipUntil, it's possible that it will remove only
    //   the new value, exposing the old value that was supposed to be
    //   overwritten.
    // * Doesn't work with PlainTableFactory in prefix mode.
    // * If you use kRemoveAndSkipUntil for table files created by compaction,
    //   consider also reducing compaction_readahead_size option.
    kRemoveAndSkipUntil,

    // Used internally by the old stacked BlobDB implementation. Returning this
    // decision from application code is not supported.
    kChangeBlobIndex,

    // Used internally by the old stacked BlobDB implementation. Returning this
    // decision from application code is not supported.
    kIOError,

    // Remove the current key-value by converting it to a SingleDelete-type
    // tombstone. Only supported for plain-key values and wide-column entities;
    // not supported for merge operands. All the caveats related to
    // SingleDeletes apply.
    kPurge,

    // Change the current key-value to the wide-column entity specified. If the
    // current key-value is already a wide-column entity, only its columns are
    // updated; if it is a plain key-value, it is converted to a wide-column
    // entity with the specified columns. Not supported for merge operands.
    // Only applicable to FilterV3/V4.
    kChangeWideColumnEntity,

    // When using the integrated BlobDB implementation, it may be possible for
    // applications to make a filtering decision for a given blob based on
    // the key only without actually reading the blob value, which saves some
    // I/O; see the FilterBlobByKey method below. Returning kUndetermined from
    // FilterBlobByKey signals that making a decision solely based on the
    // key is not possible; in this case, RocksDB reads the blob value and
    // passes the key-value to the regular filtering method. Only applicable to
    // FilterBlobByKey; returning this value from FilterV2/V3/V4 is not
    // supported.
    kUndetermined,
  };

  // Used internally by the old stacked BlobDB implementation.
  enum class BlobDecision { kKeep, kChangeValue, kCorruption, kIOError };

  // Context information for a table file creation.
  struct Context {
    // Whether this table file is created as part of a compaction including all
    // table files.
    bool is_full_compaction = false;
    // Whether this table file is created as part of a compaction requested by
    // the client.
    bool is_manual_compaction = false;
    // The lowest level among all the input files (if any) used in table
    // creation
    int input_start_level = kUnknownStartLevel;
    // The column family that will contain the created table file.
    uint32_t column_family_id = 0;
    // Reason this table file is being created.
    TableFileCreationReason reason = TableFileCreationReason::kFlush;
    // Map from all the input files (if any) used in table creation to their
    // table properties. When there are such input files but RocksDB fail to
    // load their table properties, `input_table_properties` will be an empty
    // map.
    TablePropertiesCollection input_table_properties;

    static const int kUnknownStartLevel = -1;
  };

  ~CompactionFilter() override = default;
  static const char* Type() { return "CompactionFilter"; }
  static Status CreateFromString(const ConfigOptions& config_options,
                                 const std::string& name,
                                 const CompactionFilter** result);

  // The table file creation process invokes this method before adding a kv to
  // the table file. A return value of false indicates that the kv should be
  // preserved in the new table file and a return value of true indicates
  // that this key-value should be removed (that is, converted to a tombstone).
  // The application can inspect the existing value of the key and make decision
  // based on it.
  //
  // With the default merge order, key-values that are results of merge
  // operations during table file creation are not passed into this function.
  // kMergeBeforeFilter offers eligible full results through FilterV4, which
  // can delegate here. With the default order and a mix of Put()s
  // and Merge()s on a same key, we only guarantee to process the merge operands
  // through the `CompactionFilter`s. Put()s might be processed, or might not.
  //
  // When the value is to be preserved, the application has the option
  // to modify the existing_value and pass it back through new_value.
  // value_changed needs to be set to true in this case.
  virtual bool Filter(int /*level*/, const Slice& /*key*/,
                      const Slice& /*existing_value*/,
                      std::string* /*new_value*/,
                      bool* /*value_changed*/) const {
    return false;
  }

  // The table file creation process invokes this method on every merge operand.
  // If this method returns true, the merge operand will be ignored and not
  // written out in the new table file.
  //
  // Note: If you are using a TransactionDB, it is not recommended to implement
  // FilterMergeOperand().  If a Merge operation is filtered out, TransactionDB
  // may not realize there is a write conflict and may allow a Transaction to
  // Commit that should have failed.  Instead, it is better to implement any
  // Merge filtering inside the MergeOperator.
  //
  // Note: Under WritePrepared, WriteUnprepared, and WriteCommitted
  // TransactionDB, this method is skipped for operands at or below the latest
  // published sequence, typically every operand in the input.
  virtual bool FilterMergeOperand(int /*level*/, const Slice& /*key*/,
                                  const Slice& /*operand*/) const {
    return false;
  }

  // A unified API for plain values and merge operands that may
  // return a variety of decisions (see Decision above). The `value_type`
  // parameter indicates the type of the key-value and the `existing_value`
  // contains the current value or merge operand. The `new_value` output
  // parameter can be used to set the updated value or merge operand when the
  // kChangeValue decision is made by the filter. See the description of
  // kRemoveAndSkipUntil above for the semantics of the `skip_until` output
  // parameter, and see Decision above for more information on the semantics of
  // the potential return values.
  //
  // The default implementation uses Filter() and FilterMergeOperand().
  // If you're overriding this method, no need to override the other two.
  virtual Decision FilterV2(int level, const Slice& key, ValueType value_type,
                            const Slice& existing_value, std::string* new_value,
                            std::string* /*skip_until*/) const {
    switch (value_type) {
      case ValueType::kValue: {
        bool value_changed = false;
        bool rv = Filter(level, key, existing_value, new_value, &value_changed);
        if (rv) {
          return Decision::kRemove;
        }
        return value_changed ? Decision::kChangeValue : Decision::kKeep;
      }

      case ValueType::kMergeOperand: {
        bool rv = FilterMergeOperand(level, key, existing_value);
        return rv ? Decision::kRemove : Decision::kKeep;
      }

      case ValueType::kBlobIndex:
        return Decision::kKeep;

      case ValueType::kWideColumnEntity:
      default:
        assert(false);
        return Decision::kKeep;
    }
  }

  // Wide column aware unified API. Called for plain values, merge operands, and
  // wide-column entities; the `value_type` parameter indicates the type of the
  // key-value. When the key-value is a plain value or a merge operand, the
  // `existing_value` parameter contains the existing value and the
  // `existing_columns` parameter is invalid (nullptr). When the key-value is a
  // wide-column entity, the `existing_columns` parameter contains the wide
  // columns of the existing entity and the `existing_value` parameter is
  // invalid (nullptr). The `new_value` output parameter can be used to set the
  // updated value or merge operand when the kChangeValue decision is made by
  // the filter. The `new_columns` output parameter can be used to specify
  // the pairs of column names and column values when the
  // kChangeWideColumnEntity decision is returned. See the description of
  // kRemoveAndSkipUntil above for the semantics of the `skip_until` output
  // parameter, and see Decision above for more information on the semantics of
  // the potential return values.
  //
  // For compatibility, the default implementation keeps all wide-column
  // entities, and falls back to FilterV2 for plain values and merge operands.
  // If you override this method, there is no need to override FilterV2 (or
  // Filter/FilterMergeOperand).
  //
  // Note: prefer overriding FilterV4 instead for new code; FilterV4 extends
  // this API with blob column lazy loading support.
  virtual Decision FilterV3(
      int level, const Slice& key, ValueType value_type,
      const Slice* existing_value, const WideColumns* existing_columns,
      std::string* new_value,
      std::vector<std::pair<std::string, std::string>>* /* new_columns */,
      std::string* skip_until) const {
    (void)existing_columns;

    assert(!existing_value || !existing_columns);
    assert(value_type == ValueType::kWideColumnEntity || existing_value);
    assert(value_type != ValueType::kWideColumnEntity || existing_columns);

    if (value_type == ValueType::kWideColumnEntity) {
      return Decision::kKeep;
    }

    return FilterV2(level, key, value_type, *existing_value, new_value,
                    skip_until);
  }

  // Extends FilterV3 with blob column lazy loading support. Called for plain
  // values, merge operands, and wide-column entities.
  //
  // For `ValueType::kValue`, `existing_value` contains the user value. This
  // is true whether the value was stored inline or behind a BlobIndex; plain
  // blob-backed values are eagerly resolved before FilterV4() is invoked.
  //
  // When the entity has blob columns (columns whose values are stored in blob
  // files), the `blob_resolver` parameter provides a way to lazily resolve
  // blob values on-demand. If `blob_resolver` is non-null:
  // - `existing_columns` contains all columns, but blob columns will have
  //   blob index references as their values (not the actual blob data)
  // - Call `blob_resolver->IsBlobColumn(idx)` to check if a column is a blob
  // - Call `blob_resolver->ResolveColumn(idx, &value)` or
  //   `blob_resolver->ResolveColumns(indices, &values)` to fetch blob values
  //
  // This lazy loading mechanism allows filters to avoid I/O for blob columns
  // they don't need to access.
  //
  // `blob_resolver` is non-null only when SupportsFilterV4() returns true AND
  // the entity has blob columns. For entities without blob columns, for
  // non-entity value types, and when SupportsFilterV4() returns false,
  // `blob_resolver` is nullptr and all column values in `existing_columns`
  // are already fully resolved.
  //
  // For compatibility, the default implementation delegates to FilterV3.
  // If you override this method, there is no need to override
  // FilterV3/FilterV2/Filter/FilterMergeOperand.
  virtual Decision FilterV4(
      int level, const Slice& key, ValueType value_type,
      const Slice* existing_value, const WideColumns* existing_columns,
      std::string* new_value,
      std::vector<std::pair<std::string, std::string>>* new_columns,
      std::string* skip_until, WideColumnBlobResolver* blob_resolver) const {
    (void)blob_resolver;

    return FilterV3(level, key, value_type, existing_value, existing_columns,
                    new_value, new_columns, skip_until);
  }

  // Returns true if the filter overrides FilterV4 and can handle
  // WideColumnBlobResolver (lazy blob loading). When false (default),
  // FilterV4 delegates to FilterV3 with fully resolved column values --
  // blob columns are eagerly fetched before the filter is called, ensuring
  // backward compatibility with FilterV3-only filters.
  //
  // Override this to return true if your filter overrides FilterV4 and
  // uses WideColumnBlobResolver for lazy blob loading.
  virtual bool SupportsFilterV4() const { return false; }

  // Internal (BlobDB) use only. Do not override in application code.
  virtual BlobDecision PrepareBlobOutput(const Slice& /* key */,
                                         const Slice& /* existing_value */,
                                         std::string* /* new_value */) const {
    return BlobDecision::kKeep;
  }

  // This function is deprecated. Snapshots will always be ignored for
  // `CompactionFilter`s, because we realized that not ignoring snapshots
  // doesn't provide the guarantee we initially thought it would provide.
  // Repeatable reads will not be guaranteed anyway. If you override the
  // function and returns false, we will fail the table file creation.
  virtual bool IgnoreSnapshots() const { return true; }

  // Returns a name that identifies this `CompactionFilter`.
  // The name will be printed to LOG file on start up for diagnosis.
  const char* Name() const override = 0;

  // Internal (BlobDB) use only. Do not override in application code.
  virtual bool IsStackedBlobDbInternalCompactionFilter() const { return false; }

  // In the case of BlobDB, it may be possible to reach a decision with only
  // the key without reading the actual value, saving some I/O operations.
  // Keys where the value is stored separately in a blob file will be
  // passed to this method. If the method returns a supported decision other
  // than kUndetermined, it will be considered final and performed without
  // reading the existing value. Returning kUndetermined continues with the
  // usual value-based filtering path: RocksDB eagerly resolves the blob and
  // invokes FilterV4()/FilterV3()/FilterV2() with ValueType::kValue so legacy
  // filters observe the underlying user value rather than the BlobIndex
  // encoding. If RocksDB cannot access the blob in the current table-file
  // creation context, table-file creation fails. The output parameters
  // `new_value` and `skip_until` are applicable to the decisions kChangeValue
  // and kRemoveAndSkipUntil respectively, and have the same semantics as
  // the corresponding parameters of FilterV2/V3/V4.
  virtual Decision FilterBlobByKey(int /*level*/, const Slice& /*key*/,
                                   std::string* /*new_value*/,
                                   std::string* /*skip_until*/) const {
    return Decision::kUndetermined;
  }
};

// Each thread of work involving creating table files will create a new
// `CompactionFilter` according to `ShouldFilterTableFileCreation()`. This
// allows the application to know about the different ongoing threads of work
// and makes it unnecessary for `CompactionFilter` to provide thread-safety.
//
// Exceptions MUST NOT propagate out of overridden functions into RocksDB,
// because RocksDB is not exception-safe. This could cause undefined behavior
// including data loss, unreported corruption, deadlocks, and more.
class CompactionFilterFactory : public Customizable {
 public:
  // Returns the merge order of filters created by this factory. Every
  // non-null filter it creates must return the same value from
  // CompactionFilter::GetMergeOrder(); otherwise the compaction fails with
  // InvalidArgument. A null filter means no filtering for that compaction,
  // which is allowed with either order. Same stability and concurrency
  // requirements as CompactionFilter::GetMergeOrder().
  //
  // With kMergeBeforeFilter, ShouldFilterTableFileCreation() must return
  // false for every reason other than kCompaction (checked at DB open and
  // column family creation). Flush, recovery, and other table file creation
  // do not run this order, because they can see only part of a key's history
  // and would offer the filter results that differ from compaction.
  virtual CompactionFilter::MergeOrder GetMergeOrder() const {
    return CompactionFilter::MergeOrder::kFilterBeforeMerge;
  }

  // Returns the output placement mode of filters created by this factory
  // (see CompactionFilter::OutputPlacementMode). Same stability and
  // concurrency requirements as CompactionFilter::GetOutputPlacementMode().
  // With kByUserKey, a compaction places output by user key only when the
  // filter it creates also reports kByUserKey. When the factory returns a
  // null filter, or a filter that reports kDefault, that compaction (or
  // that part of a compaction, with subcompactions) writes all of its output
  // to the last level. In kByUserKey, the answer of
  // ShouldFilterTableFileCreation(kCompaction) must not change while the DB
  // is open, because SetOptions() and SetDBOptions() check it again while
  // holding the DB mutex. So it must also be cheap, must not block, and must
  // not call into the DB.
  virtual CompactionFilter::OutputPlacementMode GetOutputPlacementMode() const {
    return CompactionFilter::OutputPlacementMode::kDefault;
  }

  ~CompactionFilterFactory() override = default;
  static const char* Type() { return "CompactionFilterFactory"; }
  static Status CreateFromString(
      const ConfigOptions& config_options, const std::string& name,
      std::shared_ptr<CompactionFilterFactory>* result);

  // Returns whether a thread creating table files for the specified `reason`
  // should invoke `CreateCompactionFilter()` and pass KVs through the returned
  // filter.
  virtual bool ShouldFilterTableFileCreation(
      TableFileCreationReason reason) const {
    // For backward compatibility, default implementation only applies
    // `CompactionFilter` to files generated by compaction.
    return reason == TableFileCreationReason::kCompaction;
  }

  virtual std::unique_ptr<CompactionFilter> CreateCompactionFilter(
      const CompactionFilter::Context& context) = 0;

  // Returns a name that identifies this `CompactionFilter` factory.
  const char* Name() const override = 0;
};

}  // namespace ROCKSDB_NAMESPACE
