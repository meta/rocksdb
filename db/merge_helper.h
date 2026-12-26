//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
#pragma once

#include <atomic>
#include <cassert>
#include <cstdint>
#include <deque>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "db/compaction/compaction_iteration_stats.h"
#include "db/dbformat.h"
#include "db/merge_context.h"
#include "db/range_del_aggregator.h"
#include "db/snapshot_checker.h"
#include "db/wide/wide_column_serialization.h"
#include "rocksdb/compaction_filter.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/wide_columns.h"
#include "table/internal_iterator.h"
#include "util/stop_watch.h"

namespace ROCKSDB_NAMESPACE {

class Comparator;
class Iterator;
class Logger;
class MergeOperator;
class Statistics;
class SystemClock;
class BlobFetcher;
class PrefetchBufferCollection;
struct CompactionIterationStats;

class MergeHelper {
 public:
  MergeHelper(Env* env, const Comparator* user_comparator,
              const MergeOperator* user_merge_operator,
              const CompactionFilter* compaction_filter,
              CompactionFilter::MergeOrder merge_order, Logger* logger,
              bool assert_valid_internal_key, SequenceNumber latest_snapshot,
              const SnapshotChecker* snapshot_checker = nullptr, int level = 0,
              Statistics* stats = nullptr,
              const std::atomic<bool>* shutting_down = nullptr);

  // Wrappers around MergeOperator::FullMergeV3() and FullMergeV4() that
  // record perf statistics. Set `update_num_ops_stats` to true if it is from a
  // user read so that the corresponding statistics are updated.
  //
  // `operands` holds the raw bytes of each operand, oldest first.
  // `operand_types` gives the type of each operand (kTypeMerge or
  // kTypeMergeEntity) in the same order, or is nullptr if every operand is
  // plain (see MergeContext::GetOperandTypes()). When the merge operator
  // supports entity operands (MergeOperator::SupportsEntityOperands()), the
  // wrappers decode the entity operands and call FullMergeV4(); otherwise they
  // call FullMergeV3(). `merge_operator_supports_entity_operands` must be
  // equal to `merge_operator->SupportsEntityOperands()`. A caller that merges
  // often, such as DBIter or the memtable insert, computes it once, so each
  // merge avoids a virtual call. The overloads that take a MergeContext send
  // entity operands, and every merge of a merge operator that opts in, to
  // TimedFullMergeWithOperandTypes(), which calls SupportsEntityOperands()
  // again. So DBIter saves the virtual call only for a merge operator that
  // does not opt in. The overloads that take an operand vector never make
  // this call.
  //
  // Returns one of the following statuses:
  // - OK: Entries were successfully merged.
  // - Corruption: Merge operator reported unsuccessful merge, or an entity
  //   operand could not be decoded. The scope of the damage will be stored in
  //   `*op_failure_scope` when `op_failure_scope` is not nullptr
  // - NotSupported: an operand is an entity but the merge operator does not
  //   support entity operands. `*op_failure_scope` is kMustMerge, so flush
  //   and compaction keep the operands.

  // Empty tag types to disambiguate overloads
  struct NoBaseValueTag {};
  static constexpr NoBaseValueTag kNoBaseValue{};

  struct PlainBaseValueTag {};
  static constexpr PlainBaseValueTag kPlainBaseValue{};

  struct WideBaseValueTag {};
  static constexpr WideBaseValueTag kWideBaseValue{};

  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, NoBaseValueTag,
                               const std::vector<Slice>& operands,
                               const std::vector<ValueType>* operand_types,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value;

    return TimedFullMergeImpl<true>(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), operands, operand_types, logger, statistics,
        clock, update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      PlainBaseValueTag, const Slice& value, const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types, Logger* logger,
      Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value(value);

    return TimedFullMergeImpl<true>(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), operands, operand_types, logger, statistics,
        clock, update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      WideBaseValueTag, const Slice& entity, const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types, Logger* logger,
      Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value;

    Slice entity_copy(entity);
    WideColumns existing_columns;

    Status s = WideColumnSerialization::DeserializeSimple(entity_copy,
                                                          existing_columns);
    if (!s.ok()) {
      return s;
    }

    existing_value = std::move(existing_columns);

    return TimedFullMergeImpl<true>(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), operands, operand_types, logger, statistics,
        clock, update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, WideBaseValueTag,
                               const WideColumns& columns,
                               const std::vector<Slice>& operands,
                               const std::vector<ValueType>* operand_types,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value(columns);

    return TimedFullMergeImpl<true>(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), operands, operand_types, logger, statistics,
        clock, update_num_ops_stats, op_failure_scope, results...);
  }

  // These overloads take the operands from `merge_context` instead of from
  // separate operand and type vectors. DBIter, GetContext, the memtable
  // lookup and MergeHelper::MergeUntil() use them.
  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, NoBaseValueTag,
                               const MergeContext& merge_context,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value;

    return TimedFullMergeFromContext(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), merge_context, logger, statistics, clock,
        update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, PlainBaseValueTag,
                               const Slice& value,
                               const MergeContext& merge_context,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value(value);

    return TimedFullMergeFromContext(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), merge_context, logger, statistics, clock,
        update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, WideBaseValueTag,
                               const Slice& entity,
                               const MergeContext& merge_context,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value;

    Slice entity_copy(entity);
    WideColumns existing_columns;

    Status s = WideColumnSerialization::DeserializeSimple(entity_copy,
                                                          existing_columns);
    if (!s.ok()) {
      return s;
    }

    existing_value = std::move(existing_columns);

    return TimedFullMergeFromContext(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), merge_context, logger, statistics, clock,
        update_num_ops_stats, op_failure_scope, results...);
  }

  template <typename... ResultTs>
  static Status TimedFullMerge(const MergeOperator* merge_operator,
                               bool merge_operator_supports_entity_operands,
                               const Slice& key, WideBaseValueTag,
                               const WideColumns& columns,
                               const MergeContext& merge_context,
                               Logger* logger, Statistics* statistics,
                               SystemClock* clock, bool update_num_ops_stats,
                               MergeOperator::OpFailureScope* op_failure_scope,
                               ResultTs... results) {
    MergeOperator::MergeOperationInputV3::ExistingValue existing_value(columns);

    return TimedFullMergeFromContext(
        merge_operator, merge_operator_supports_entity_operands, key,
        std::move(existing_value), merge_context, logger, statistics, clock,
        update_num_ops_stats, op_failure_scope, results...);
  }

  // During compaction, merge entries until we hit
  //     - a corrupted key
  //     - a Put/Delete,
  //     - a different user key,
  //     - with user-defined timestamps, an older timestamp of the same user key
  //       when the newest version seen is not eligible for GC (its timestamp
  //       is not below full_history_ts_low),
  //     - a specific sequence number (snapshot boundary),
  //     - REMOVE_AND_SKIP_UNTIL returned from compaction filter,
  //  or - the end of iteration
  //
  // The result(s) of the merge can be accessed in `MergeHelper::keys()` and
  // `MergeHelper::values()`, which are invalidated the next time `MergeUntil()`
  // is called. `MergeOutputIterator` is specially designed to iterate the
  // results of a `MergeHelper`'s most recent `MergeUntil()`.
  //
  // iter: (IN)  points to the first merge type entry
  //       (OUT) points to the first entry not included in the merge process
  // range_del_agg: (IN) filters merge operands covered by range tombstones.
  // stop_before: (IN) a sequence number that merge should not cross.
  //                   0 means no restriction
  // at_bottom:   (IN) true if the iterator covers the bottem level, which means
  //                   we could reach the start of the history of this user key.
  // allow_data_in_errors: (IN) if true, data details will be displayed in
  //                   error/log messages.
  // blob_fetcher: (IN) blob fetcher object for the compaction's input version.
  // full_history_ts_low: (IN) with user-defined timestamps, the oldest
  //                   timestamp that reads may use. Versions below it are
  //                   eligible for GC. nullptr means no version is eligible.
  // prefetch_buffers: (IN/OUT) a collection of blob file prefetch buffers
  //                            used for compaction readahead.
  // c_iter_stats: (OUT) compaction iteration statistics.
  //
  // Returns one of the following statuses:
  // - OK: Entries were successfully merged.
  // - MergeInProgress: Output consists of merge operands only.
  // - Corruption: Merge operator reported unsuccessful merge or a corrupted
  //   key has been encountered and not expected (applies only when compiling
  //   with asserts removed).
  // - ShutdownInProgress: interrupted by shutdown (*shutting_down == true).
  // - The error of FilterMerge(): the compaction filter got an entity operand
  //   that cannot be decoded, returned new columns that cannot be serialized,
  //   or changed an operand (plain or entity) to one of 4 GB or larger.
  //
  // REQUIRED: The first key in the input is not corrupted.
  Status MergeUntil(InternalIterator* iter,
                    CompactionRangeDelAggregator* range_del_agg,
                    const SequenceNumber stop_before, const bool at_bottom,
                    const bool allow_data_in_errors,
                    const BlobFetcher* blob_fetcher,
                    const std::string* const full_history_ts_low,
                    PrefetchBufferCollection* prefetch_buffers,
                    CompactionIterationStats* c_iter_stats);

  // Filters a merge operand using the compaction filter specified
  // in the constructor, and sets `*decision` to the decision that the filter
  // made. Uses compaction_filter_value_ and compaction_filter_skip_until_ for
  // the optional outputs of compaction filter.
  // REQUIRES: the constructor got a compaction filter.
  // user_key includes timestamp if user-defined timestamp is enabled.
  // `type` is the operand type (kTypeMerge or kTypeMergeEntity). An entity
  // operand is passed to the filter as kMergeOperandEntity with its columns.
  // After kChangeValue or kChangeWideColumnEntity, compaction_filter_value_
  // holds the new operand (a plain operand, or a serialized entity operand)
  // and compaction_filter_value_type_ holds its type.
  // Returns a non-OK status if the entity operand cannot be decoded, the new
  // columns cannot be serialized, or the changed operand (plain or entity) is
  // 4 GB or larger. Unlike a partial merge, which can keep
  // the operands, the filter has no safe fallback, so MergeUntil() returns the
  // error and the compaction fails.
  Status FilterMerge(const Slice& user_key, ValueType type,
                     const Slice& value_slice,
                     CompactionFilter::Decision* decision);

  // Query the merge result
  // These are valid until the next MergeUntil call
  // If the merging was successful:
  //   - keys() contains a single element with the latest sequence number of
  //     the merges. The type will be Put or Merge. See IMPORTANT 1 note, below.
  //   - values() contains a single element with the result of merging all the
  //     operands together
  //
  //   IMPORTANT 1: the key type could change after the MergeUntil call.
  //        Put/Delete + Merge + ... + Merge => Put
  //        Merge + ... + Merge => Merge
  //
  // If the merge operator is not associative, and if a Put/Delete is not found
  // then the merging will be unsuccessful. In this case:
  //   - keys() contains the list of internal keys seen in order of iteration.
  //   - values() contains the list of values (merges) seen in the same order.
  //              values() is parallel to keys() so that the first entry in
  //              keys() is the key associated with the first entry in values()
  //              and so on. These lists will be the same length.
  //              All of these pairs will be merges over the same user key.
  //              See IMPORTANT 2 note below.
  //
  //   IMPORTANT 2: The entries were traversed in order from BACK to FRONT.
  //                So keys().back() was the first key seen by iterator.
  // TODO: Re-style this comment to be like the first one
  const std::deque<std::string>& keys() const { return keys_; }

  enum class Outcome { kUncombined, kFull, kPartial };
  Outcome outcome() const { return outcome_; }
  bool aggregate_eligible() const { return aggregate_eligible_; }
  CompactionFilter::MergeOrder merge_order() const { return merge_order_; }
  bool OperandEligible(SequenceNumber seq) const {
    return seq > latest_snapshot_;
  }
  const std::vector<Slice>& values() const {
    return merge_context_.GetOperands();
  }
  uint64_t TotalFilterTime() const { return total_filter_time_; }
  bool HasOperator() const { return user_merge_operator_ != nullptr; }

  // If compaction filter returned REMOVE_AND_SKIP_UNTIL, this method will
  // return true and fill *until with the key to which we should skip.
  // If true, keys() and values() are empty.
  bool FilteredUntil(Slice* skip_until) const {
    if (!has_compaction_filter_skip_until_) {
      return false;
    }
    assert(compaction_filter_ != nullptr);
    assert(skip_until != nullptr);
    assert(compaction_filter_skip_until_.Valid());
    *skip_until = compaction_filter_skip_until_.Encode();
    return true;
  }

 private:
  Env* env_;
  SystemClock* clock_;
  const Comparator* user_comparator_;
  const MergeOperator* user_merge_operator_;
  // Caches user_merge_operator_->SupportsEntityOperands(). It is false when
  // there is no merge operator. The constructor computes it once, so each
  // merge avoids a virtual call.
  const bool merge_operator_supports_entity_operands_;
  const CompactionFilter* compaction_filter_;
  const CompactionFilter::MergeOrder merge_order_;
  Outcome outcome_ = Outcome::kUncombined;
  bool aggregate_eligible_ = true;
  const std::atomic<bool>* shutting_down_;
  Logger* logger_;
  bool assert_valid_internal_key_;  // enforce no internal key corruption?
  bool allow_single_operand_;
  SequenceNumber latest_snapshot_;
  const SnapshotChecker* const snapshot_checker_;
  int level_;

  // the scratch area that holds the result of MergeUntil
  // valid up to the next MergeUntil call

  // Keeps track of the sequence of keys seen
  std::deque<std::string> keys_;
  // Parallel with keys_; stores the operands
  mutable MergeContext merge_context_;

  StopWatchNano<> filter_timer_;
  uint64_t total_filter_time_;
  Statistics* stats_;

  bool has_compaction_filter_skip_until_ = false;
  std::string compaction_filter_value_;
  ValueType compaction_filter_value_type_ = kTypeMerge;
  InternalKey compaction_filter_skip_until_;

  bool IsShuttingDown() {
    // This is a best-effort facility, so memory_order_relaxed is sufficient.
    return shutting_down_ && shutting_down_->load(std::memory_order_relaxed);
  }

  // A merge result as the visitors in merge_helper.cc see it: a new plain
  // value, new wide columns, an existing plain operand (Slice), or an
  // existing entity operand (its serialized bytes). ExistingEntityOperand is a
  // separate type because a bare Slice already means an existing plain
  // operand. The TimedFullMergeImpl() overloads store the result in the form
  // that their callers ask for: copied into a string, pinned as
  // `result_operand` (used by DBIter), or set in PinnableWideColumns.
  struct ExistingEntityOperand {
    Slice serialized;
  };
  using MergeResult =
      std::variant<std::string,
                   MergeOperator::MergeOperationOutputV3::NewColumns, Slice,
                   ExistingEntityOperand>;

  // Builds the operand list for FullMergeV4() and PartialMergeMultiV2(). Each
  // entity operand is decoded into columns that point into `operands`.
  static Status DecodeOperands(
      const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types,
      std::vector<MergeOperator::MergeOperand>* decoded);

  // Calls PartialMergeMultiV2() on the collected operands. On success, returns
  // true and sets `*result` and `*result_type` (kTypeMerge or
  // kTypeMergeEntity). A decode or serialization failure returns false, which
  // keeps the operands unmerged.
  // REQUIRES: the merge operator supports entity operands. MergeUntil() calls
  // PartialMergeMulti() itself for other merge operators.
  bool PartialMergeTypedOperands(const Slice& user_key, std::string* result,
                                 ValueType* result_type);

  // Chooses which full merge function to call for the operands of
  // `merge_context`. If no operand is an entity and the merge operator does
  // not support entity operands, it calls TimedFullMergePlain(). Otherwise it
  // calls TimedFullMergeWithOperandTypes(). Both functions have the same
  // parameters, so this function only picks a function pointer and makes one
  // call. That keeps it small enough for the compiler to inline.
  static Status TimedFullMergeFromContext(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
      Slice* result_operand, ValueType* result_type) {
    assert(merge_operator_supports_entity_operands ==
           merge_operator->SupportsEntityOperands());
    Status (*impl)(const MergeOperator*, const Slice&,
                   MergeOperator::MergeOperationInputV3::ExistingValue&&,
                   const MergeContext&, Logger*, Statistics*, SystemClock*,
                   bool, MergeOperator::OpFailureScope*, std::string*, Slice*,
                   ValueType*) = &TimedFullMergePlain;
    if (UNLIKELY(merge_operator_supports_entity_operands ||
                 merge_context.HasEntityOperand())) {
      impl = &TimedFullMergeWithOperandTypes;
    }
    return impl(merge_operator, key, std::move(existing_value), merge_context,
                logger, statistics, clock, update_num_ops_stats,
                op_failure_scope, result, result_operand, result_type);
  }

  static Status TimedFullMergeFromContext(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope,
      std::string* result_value, PinnableWideColumns* result_entity) {
    assert(merge_operator_supports_entity_operands ==
           merge_operator->SupportsEntityOperands());
    Status (*impl)(const MergeOperator*, const Slice&,
                   MergeOperator::MergeOperationInputV3::ExistingValue&&,
                   const MergeContext&, Logger*, Statistics*, SystemClock*,
                   bool, MergeOperator::OpFailureScope*, std::string*,
                   PinnableWideColumns*) = &TimedFullMergePlain;
    if (UNLIKELY(merge_operator_supports_entity_operands ||
                 merge_context.HasEntityOperand())) {
      impl = &TimedFullMergeWithOperandTypes;
    }
    return impl(merge_operator, key, std::move(existing_value), merge_context,
                logger, statistics, clock, update_num_ops_stats,
                op_failure_scope, result_value, result_entity);
  }

  // Calls TimedFullMergeImpl<false>(). That function calls FullMergeV3() and
  // does not check for entity operands. So a merge of plain operands pays only
  // for the one check in TimedFullMergeFromContext().
  static Status TimedFullMergePlain(
      const MergeOperator* merge_operator, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
      Slice* result_operand, ValueType* result_type);
  static Status TimedFullMergePlain(
      const MergeOperator* merge_operator, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope,
      std::string* result_value, PinnableWideColumns* result_entity);

  // Calls TimedFullMergeImpl<true>() with the operand types of
  // `merge_context`. It calls merge_operator->SupportsEntityOperands() itself,
  // because it has the same parameters as TimedFullMergePlain(). It runs only
  // for entity operands or a merge operator that opts in.
  static Status TimedFullMergeWithOperandTypes(
      const MergeOperator* merge_operator, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
      Slice* result_operand, ValueType* result_type);
  static Status TimedFullMergeWithOperandTypes(
      const MergeOperator* merge_operator, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const MergeContext& merge_context, Logger* logger, Statistics* statistics,
      SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope,
      std::string* result_value, PinnableWideColumns* result_entity);

  // kWithOperandTypes is false only for TimedFullMergePlain(). That function
  // handles only plain operands with a merge operator that does not support
  // entity operands. The code then calls FullMergeV3() with no check for
  // entity operands.
  template <bool kWithOperandTypes, typename Visitor>
  static Status TimedFullMergeCommonImpl(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types, Logger* logger,
      Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, Visitor&& visitor);

  // Variant that exposes the merge result directly (in serialized form for wide
  // columns) as well as its value type. Used by iterator and compaction.
  template <bool kWithOperandTypes>
  static Status TimedFullMergeImpl(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types, Logger* logger,
      Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
      Slice* result_operand, ValueType* result_type);

  // Variant that exposes the merge result translated into the form requested by
  // the client. (For example, if the result is a wide-column structure but the
  // client requested the results in plain-value form, the value of the default
  // column is returned.) Used by point lookups.
  template <bool kWithOperandTypes>
  static Status TimedFullMergeImpl(
      const MergeOperator* merge_operator,
      bool merge_operator_supports_entity_operands, const Slice& key,
      MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
      const std::vector<Slice>& operands,
      const std::vector<ValueType>* operand_types, Logger* logger,
      Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
      MergeOperator::OpFailureScope* op_failure_scope,
      std::string* result_value, PinnableWideColumns* result_entity);
};

// MergeOutputIterator can be used to iterate over the result of a merge.
class MergeOutputIterator {
 public:
  // The MergeOutputIterator is bound to a MergeHelper instance.
  explicit MergeOutputIterator(const MergeHelper* merge_helper);

  // Seeks to the first record in the output.
  void SeekToFirst();
  // Advances to the next record in the output.
  void Next();
  void Invalidate() {
    it_keys_ = merge_helper_->keys().rend();
    it_values_ = merge_helper_->values().rend();
  }

  Slice key() { return Slice(*it_keys_); }
  Slice value() { return Slice(*it_values_); }
  bool Valid() const { return it_keys_ != merge_helper_->keys().rend(); }

 private:
  const MergeHelper* merge_helper_;
  std::deque<std::string>::const_reverse_iterator it_keys_;
  std::vector<Slice>::const_reverse_iterator it_values_;
};

}  // namespace ROCKSDB_NAMESPACE
