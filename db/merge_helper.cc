//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/merge_helper.h"

#include <cstddef>
#include <limits>
#include <memory>
#include <string>
#include <variant>

#include "db/blob/blob_fetcher.h"
#include "db/blob/blob_index.h"
#include "db/blob/prefetch_buffer_collection.h"
#include "db/compaction/compaction_iteration_stats.h"
#include "db/dbformat.h"
#include "db/seqno_to_time_mapping.h"
#include "db/wide/wide_column_serialization.h"
#include "db/wide/wide_columns_helper.h"
#include "file/file_prefetch_buffer.h"
#include "logging/logging.h"
#include "monitoring/perf_context_imp.h"
#include "monitoring/perf_step_timer.h"
#include "monitoring/statistics_impl.h"
#include "port/likely.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/system_clock.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "util/overload.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// Serializes new columns from a merge operator or a compaction filter, which
// need not be sorted, as a wide-column entity into `*output`. Clears
// `*output` first. Fails if two columns have the same name.
Status SerializeNewColumns(
    const MergeOperator::MergeOperationOutputV3::NewColumns& new_columns,
    std::string* output) {
  WideColumns sorted_columns;
  sorted_columns.reserve(new_columns.size());
  for (const auto& column : new_columns) {
    sorted_columns.emplace_back(column.first, column.second);
  }
  WideColumnsHelper::SortColumns(sorted_columns);
  output->clear();
  return WideColumnSerialization::Serialize(sorted_columns, *output);
}

}  // namespace

MergeHelper::MergeHelper(Env* env, const Comparator* user_comparator,
                         const MergeOperator* user_merge_operator,
                         const CompactionFilter* compaction_filter,
                         CompactionFilter::MergeOrder merge_order,
                         Logger* logger, bool assert_valid_internal_key,
                         SequenceNumber latest_snapshot,
                         const SnapshotChecker* snapshot_checker, int level,
                         Statistics* stats,
                         const std::atomic<bool>* shutting_down)
    : env_(env),
      clock_(env->GetSystemClock().get()),
      user_comparator_(user_comparator),
      user_merge_operator_(user_merge_operator),
      merge_operator_supports_entity_operands_(
          user_merge_operator != nullptr &&
          user_merge_operator->SupportsEntityOperands()),
      compaction_filter_(compaction_filter),
      merge_order_(merge_order),
      shutting_down_(shutting_down),
      logger_(logger),
      assert_valid_internal_key_(assert_valid_internal_key),
      allow_single_operand_(false),
      latest_snapshot_(latest_snapshot),
      snapshot_checker_(snapshot_checker),
      level_(level),
      keys_(),
      filter_timer_(clock_),
      total_filter_time_(0U),
      stats_(stats) {
  assert(user_comparator_ != nullptr);
  if (user_merge_operator_) {
    allow_single_operand_ = user_merge_operator_->AllowSingleOperand();
  }
}

Status MergeHelper::DecodeOperands(
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types,
    std::vector<MergeOperator::MergeOperand>* decoded) {
  assert(decoded);
  assert(!operand_types || operand_types->size() == operands.size());

  decoded->clear();
  decoded->reserve(operands.size());
  for (size_t i = 0; i < operands.size(); ++i) {
    if (!operand_types || (*operand_types)[i] == kTypeMerge) {
      decoded->emplace_back(operands[i]);
      continue;
    }
    assert((*operand_types)[i] == kTypeMergeEntity);
    // Entity operands are always written in version 1 format (inline values
    // only), so the decoded columns point into the operand bytes.
    Slice input = operands[i];
    WideColumns columns;
    Status s = WideColumnSerialization::DeserializeSimple(input, columns);
    if (!s.ok()) {
      return s;
    }
    decoded->emplace_back(std::move(columns));
  }
  return Status::OK();
}

template <bool kWithOperandTypes, typename Visitor>
Status MergeHelper::TimedFullMergeCommonImpl(
    const MergeOperator* merge_operator,
    bool merge_operator_supports_entity_operands, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types, Logger* logger,
    Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, Visitor&& visitor) {
  assert(merge_operator);
  assert(!operands.empty());

  if (update_num_ops_stats) {
    RecordInHistogram(statistics, READ_NUM_MERGE_OPERANDS,
                      static_cast<uint64_t>(operands.size()));
  }

  // kWithOperandTypes is false only when every operand is plain and the merge
  // operator does not support entity operands (see TimedFullMergeCommonImpl()
  // in merge_helper.h). The caller passes SupportsEntityOperands() as
  // `merge_operator_supports_entity_operands`, so this function makes no
  // virtual call for it in release builds. The assert below checks the value
  // in debug builds.
  assert(merge_operator_supports_entity_operands ==
         merge_operator->SupportsEntityOperands());
  assert(kWithOperandTypes || !operand_types);
  assert(kWithOperandTypes || !merge_operator_supports_entity_operands);
  const bool supports_entity_operands =
      kWithOperandTypes && merge_operator_supports_entity_operands;
  if (UNLIKELY(kWithOperandTypes && operand_types &&
               !supports_entity_operands)) {
    // The key has an entity operand but the merge operator cannot read it,
    // for example after a reopen with a different merge operator. kMustMerge
    // lets flush and compaction keep the operands.
    RecordTick(statistics, NUMBER_MERGE_FAILURES);
    if (op_failure_scope) {
      *op_failure_scope = MergeOperator::OpFailureScope::kMustMerge;
    }
    return Status::NotSupported(
        "Merge operator does not support entity merge operands");
  }

  // Records a failed merge and sets the failure scope for the caller.
  auto fail = [&](MergeOperator::OpFailureScope failure_scope) -> Status {
    RecordTick(statistics, NUMBER_MERGE_FAILURES);

    if (op_failure_scope) {
      *op_failure_scope = failure_scope;
      // Apply default per merge_operator.h
      if (*op_failure_scope == MergeOperator::OpFailureScope::kDefault) {
        *op_failure_scope = MergeOperator::OpFailureScope::kTryMerge;
      }
    }

    return Status::Corruption(Status::SubCode::kMergeOperatorFailed);
  };

  if (!supports_entity_operands) {
    // The V3 path, used by every merge operator that does not opt in. Its
    // result variant holds a subset of the MergeResult alternatives, so the
    // visitor takes it directly, without a MergeResult in between.
    const MergeOperator::MergeOperationInputV3 merge_in(
        key, std::move(existing_value), operands, logger);
    MergeOperator::MergeOperationOutputV3 merge_out;

    bool success = false;
    {
      StopWatchNano timer(clock, statistics != nullptr);
      PERF_TIMER_GUARD(merge_operator_time_nanos);

      success = merge_operator->FullMergeV3(merge_in, &merge_out);

      RecordTick(statistics, MERGE_OPERATION_TOTAL_TIME,
                 statistics ? timer.ElapsedNanos() : 0);
    }

    if (!success) {
      return fail(merge_out.op_failure_scope);
    }

    return std::visit(std::forward<Visitor>(visitor),
                      std::move(merge_out.new_value));
  }

  std::vector<MergeOperator::MergeOperand> decoded_operands;
  {
    Status s = DecodeOperands(operands, operand_types, &decoded_operands);
    if (!s.ok()) {
      // A corrupt entity operand fails the merge like a merge operator
      // failure that leaves the scope at kDefault, which means kTryMerge (see
      // OpFailureScope in merge_operator.h).
      RecordTick(statistics, NUMBER_MERGE_FAILURES);
      if (op_failure_scope) {
        *op_failure_scope = MergeOperator::OpFailureScope::kTryMerge;
      }
      return s;
    }
  }

  const MergeOperator::MergeOperationInputV4 merge_in(
      key, std::move(existing_value), decoded_operands, logger);
  MergeOperator::MergeOperationOutputV4 merge_out;

  bool success = false;
  {
    StopWatchNano timer(clock, statistics != nullptr);
    PERF_TIMER_GUARD(merge_operator_time_nanos);

    success = merge_operator->FullMergeV4(merge_in, &merge_out);

    RecordTick(statistics, MERGE_OPERATION_TOTAL_TIME,
               statistics ? timer.ElapsedNanos() : 0);
  }

  if (!success) {
    return fail(merge_out.op_failure_scope);
  }

  MergeResult result;
  std::visit(
      overload{
          [&](std::string&& new_value) { result = std::move(new_value); },
          [&](MergeOperator::MergeOperationOutputV4::NewColumns&& new_columns) {
            result = std::move(new_columns);
          },
          [&](MergeOperator::MergeOperationOutputV4::ExistingOperand&&
                  existing) {
            if (existing.index >= operands.size()) {
              // A merge operator bug; report it as a failed merge.
              success = false;
            } else if (operand_types &&
                       (*operand_types)[existing.index] == kTypeMergeEntity) {
              result = ExistingEntityOperand{operands[existing.index]};
            } else {
              result = operands[existing.index];
            }
          }},
      std::move(merge_out.new_value));
  if (!success) {
    return fail(merge_out.op_failure_scope);
  }

  return std::visit(std::forward<Visitor>(visitor), std::move(result));
}

template <bool kWithOperandTypes>
Status MergeHelper::TimedFullMergeImpl(
    const MergeOperator* merge_operator,
    bool merge_operator_supports_entity_operands, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types, Logger* logger,
    Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
    Slice* result_operand, ValueType* result_type) {
  assert(result);
  assert(result_type);

  // Each visitor lambda captures one reference to this struct instead of one
  // reference per output. The lambdas are smaller, so building the visitor
  // takes fewer instructions.
  struct {
    std::string* result;
    Slice* result_operand;
    ValueType* result_type;
  } out{result, result_operand, result_type};

  auto visitor = overload{
      [&out](std::string&& new_value) -> Status {
        *out.result_type = kTypeValue;

        if (out.result_operand) {
          *out.result_operand = Slice(nullptr, 0);
        }

        *out.result = std::move(new_value);

        return Status::OK();
      },
      [&out](MergeOperator::MergeOperationOutputV3::NewColumns&& new_columns)
          -> Status {
        *out.result_type = kTypeWideColumnEntity;

        if (out.result_operand) {
          *out.result_operand = Slice(nullptr, 0);
        }

        return SerializeNewColumns(new_columns, out.result);
      },
      [&out](Slice&& operand) -> Status {
        *out.result_type = kTypeValue;

        if (out.result_operand) {
          *out.result_operand = operand;
          out.result->clear();
        } else {
          out.result->assign(operand.data(), operand.size());
        }

        return Status::OK();
      },
      [&out](ExistingEntityOperand&& operand) -> Status {
        // An entity operand is already serialized in the entity format.
        *out.result_type = kTypeWideColumnEntity;

        if (out.result_operand) {
          *out.result_operand = operand.serialized;
          out.result->clear();
        } else {
          out.result->assign(operand.serialized.data(),
                             operand.serialized.size());
        }

        return Status::OK();
      }};

  Status s = TimedFullMergeCommonImpl<kWithOperandTypes>(
      merge_operator, merge_operator_supports_entity_operands, key,
      std::move(existing_value), operands, operand_types, logger, statistics,
      clock, update_num_ops_stats, op_failure_scope, std::move(visitor));
  if (s.ok()) {
    // Check merge result fits in uint32_t (a BlockBuilder assumption)
    size_t result_size = (result_operand && !result_operand->empty())
                             ? result_operand->size()
                             : result->size();
    if (UNLIKELY(result_size > std::numeric_limits<uint32_t>::max())) {
      return Status::Corruption("Merge result exceeds 4GB limit");
    }
  }
  return s;
}

template <bool kWithOperandTypes>
Status MergeHelper::TimedFullMergeImpl(
    const MergeOperator* merge_operator,
    bool merge_operator_supports_entity_operands, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types, Logger* logger,
    Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result_value,
    PinnableWideColumns* result_entity) {
  assert(result_value || result_entity);
  assert(!result_value || !result_entity);

  // Each visitor lambda captures one reference to this struct instead of one
  // reference per output. The lambdas are smaller, so building the visitor
  // takes fewer instructions.
  struct {
    std::string* result_value;
    PinnableWideColumns* result_entity;
  } out{result_value, result_entity};

  auto visitor = overload{
      [&out](std::string&& new_value) -> Status {
        if (out.result_value) {
          *out.result_value = std::move(new_value);

          return Status::OK();
        }

        assert(out.result_entity);
        out.result_entity->SetPlainValue(std::move(new_value));

        return Status::OK();
      },
      [&out](MergeOperator::MergeOperationOutputV3::NewColumns&& new_columns)
          -> Status {
        if (out.result_value) {
          if (!new_columns.empty() &&
              new_columns.front().first == kDefaultWideColumnName) {
            *out.result_value = std::move(new_columns.front().second);
          } else {
            out.result_value->clear();
          }

          return Status::OK();
        }

        assert(out.result_entity);

        std::string result;
        Status s = SerializeNewColumns(new_columns, &result);
        if (!s.ok()) {
          out.result_entity->Reset();
          return s;
        }

        return out.result_entity->SetWideColumnValue(std::move(result));
      },
      [&out](Slice&& operand) -> Status {
        if (out.result_value) {
          out.result_value->assign(operand.data(), operand.size());

          return Status::OK();
        }

        assert(out.result_entity);
        out.result_entity->SetPlainValue(operand);

        return Status::OK();
      },
      [&out](ExistingEntityOperand&& operand) -> Status {
        if (out.result_value) {
          Slice value_of_default;
          bool is_blob_reference = false;
          Status s = WideColumnSerialization::GetValueOfDefaultColumn(
              operand.serialized, value_of_default, is_blob_reference);
          if (!s.ok()) {
            return s;
          }
          // Entity operands are always written with inline values only.
          if (UNLIKELY(is_blob_reference)) {
            return Status::Corruption(
                "Unexpected blob reference in entity merge operand");
          }
          out.result_value->assign(value_of_default.data(),
                                   value_of_default.size());

          return Status::OK();
        }

        assert(out.result_entity);
        return out.result_entity->SetWideColumnValue(operand.serialized);
      }};

  Status s = TimedFullMergeCommonImpl<kWithOperandTypes>(
      merge_operator, merge_operator_supports_entity_operands, key,
      std::move(existing_value), operands, operand_types, logger, statistics,
      clock, update_num_ops_stats, op_failure_scope, std::move(visitor));
  if (s.ok()) {
    // Check merge result fits in uint32_t (a BlockBuilder assumption). For an
    // entity result this is the V1-serialized size that will actually be
    // stored, so use SerializedSizeV1() rather than payload_size().
    size_t result_size = result_value
                             ? result_value->size()
                             : WideColumnSerialization::SerializedSizeV1(
                                   result_entity->columns());
    if (UNLIKELY(result_size > std::numeric_limits<uint32_t>::max())) {
      return Status::Corruption("Merge result exceeds 4GB");
    }
  }
  return s;
}

template Status MergeHelper::TimedFullMergeImpl<true>(
    const MergeOperator* merge_operator,
    bool merge_operator_supports_entity_operands, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types, Logger* logger,
    Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
    Slice* result_operand, ValueType* result_type);
template Status MergeHelper::TimedFullMergeImpl<true>(
    const MergeOperator* merge_operator,
    bool merge_operator_supports_entity_operands, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const std::vector<Slice>& operands,
    const std::vector<ValueType>* operand_types, Logger* logger,
    Statistics* statistics, SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result_value,
    PinnableWideColumns* result_entity);

Status MergeHelper::TimedFullMergePlain(
    const MergeOperator* merge_operator, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const MergeContext& merge_context, Logger* logger, Statistics* statistics,
    SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
    Slice* result_operand, ValueType* result_type) {
  return TimedFullMergeImpl<false>(
      merge_operator, false /* merge_operator_supports_entity_operands */, key,
      std::move(existing_value), merge_context.GetOperands(),
      nullptr /* operand_types */, logger, statistics, clock,
      update_num_ops_stats, op_failure_scope, result, result_operand,
      result_type);
}

Status MergeHelper::TimedFullMergePlain(
    const MergeOperator* merge_operator, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const MergeContext& merge_context, Logger* logger, Statistics* statistics,
    SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result_value,
    PinnableWideColumns* result_entity) {
  return TimedFullMergeImpl<false>(
      merge_operator, false /* merge_operator_supports_entity_operands */, key,
      std::move(existing_value), merge_context.GetOperands(),
      nullptr /* operand_types */, logger, statistics, clock,
      update_num_ops_stats, op_failure_scope, result_value, result_entity);
}

Status MergeHelper::TimedFullMergeWithOperandTypes(
    const MergeOperator* merge_operator, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const MergeContext& merge_context, Logger* logger, Statistics* statistics,
    SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result,
    Slice* result_operand, ValueType* result_type) {
  return TimedFullMergeImpl<true>(
      merge_operator, merge_operator->SupportsEntityOperands(), key,
      std::move(existing_value), merge_context.GetOperands(),
      merge_context.GetOperandTypes(), logger, statistics, clock,
      update_num_ops_stats, op_failure_scope, result, result_operand,
      result_type);
}

Status MergeHelper::TimedFullMergeWithOperandTypes(
    const MergeOperator* merge_operator, const Slice& key,
    MergeOperator::MergeOperationInputV3::ExistingValue&& existing_value,
    const MergeContext& merge_context, Logger* logger, Statistics* statistics,
    SystemClock* clock, bool update_num_ops_stats,
    MergeOperator::OpFailureScope* op_failure_scope, std::string* result_value,
    PinnableWideColumns* result_entity) {
  return TimedFullMergeImpl<true>(
      merge_operator, merge_operator->SupportsEntityOperands(), key,
      std::move(existing_value), merge_context.GetOperands(),
      merge_context.GetOperandTypes(), logger, statistics, clock,
      update_num_ops_stats, op_failure_scope, result_value, result_entity);
}

// PRE:  iter points to the first merge type entry
// POST: iter points to the first entry beyond the merge process (or the end)
//       keys_, operands_ are updated to reflect the merge result.
//       keys_ stores the list of keys encountered while merging.
//       operands_ stores the list of merge operands encountered while merging.
//       keys_[i] corresponds to operands_[i] for each i.
//
// TODO: Avoid the snapshot stripe map lookup in CompactionRangeDelAggregator
// and just pass the StripeRep corresponding to the stripe being merged.
Status MergeHelper::MergeUntil(InternalIterator* iter,
                               CompactionRangeDelAggregator* range_del_agg,
                               const SequenceNumber stop_before,
                               const bool at_bottom,
                               const bool allow_data_in_errors,
                               const BlobFetcher* blob_fetcher,
                               const std::string* const full_history_ts_low,
                               PrefetchBufferCollection* prefetch_buffers,
                               CompactionIterationStats* c_iter_stats) {
  // Get a copy of the internal key, before it's invalidated by iter->Next()
  // Also maintain the list of merge operands seen.
  assert(HasOperator());
  keys_.clear();
  merge_context_.Clear();
  has_compaction_filter_skip_until_ = false;
  outcome_ = Outcome::kUncombined;
  aggregate_eligible_ = true;
  assert(user_merge_operator_);
  assert(user_comparator_);
  const size_t ts_sz = user_comparator_->timestamp_size();
  if (full_history_ts_low) {
    assert(ts_sz > 0);
    assert(ts_sz == full_history_ts_low->size());
  }
  bool first_key = true;

  // We need to parse the internal key again as the parsed key is
  // backed by the internal key!
  // Assume no internal key corruption as it has been successfully parsed
  // by the caller.
  // original_key_is_iter variable is just caching the information:
  // original_key_is_iter == (iter->key().ToString() == original_key)
  bool original_key_is_iter = true;
  std::string original_key = iter->key().ToString();
  // Important:
  // orig_ikey is backed by original_key if keys_.empty()
  // orig_ikey is backed by keys_.back() if !keys_.empty()
  ParsedInternalKey orig_ikey;

  Status s = ParseInternalKey(original_key, &orig_ikey, allow_data_in_errors);
  assert(s.ok());
  if (!s.ok()) {
    return s;
  }

  assert(IsMergeOperandType(orig_ikey.type));

  bool hit_the_next_user_key = false;
  // With user-defined timestamps, a version of a user key is eligible for GC
  // when its timestamp is below full_history_ts_low. No read can use a
  // timestamp below full_history_ts_low, so such versions may be combined.
  // Without full_history_ts_low, no version is eligible.
  const auto gc_eligible = [&](const Slice& user_key) {
    return full_history_ts_low != nullptr &&
           user_comparator_->CompareTimestamp(
               ExtractTimestampFromUserKey(user_key, ts_sz),
               *full_history_ts_low) < 0;
  };
  // Set when two collected operands have different timestamps. The loop reads
  // the versions of one user key from the newest timestamp to the oldest.
  // orig_ikey is the first key that the loop saw. Once an operand is collected,
  // orig_ikey is the first collected operand, which has the newest timestamp.
  // The debug check after the loop reads this flag.
  bool operands_have_different_ts = false;
  for (; iter->Valid(); iter->Next(), original_key_is_iter = false) {
    if (IsShuttingDown()) {
      s = Status::ShutdownInProgress();
      return s;
    }
    // Skip range tombstones emitted by the compaction iterator.
    if (iter->IsDeleteRangeSentinelKey()) {
      continue;
    }

    ParsedInternalKey ikey;
    assert(keys_.size() == merge_context_.GetNumOperands());

    Status pik_status =
        ParseInternalKey(iter->key(), &ikey, allow_data_in_errors);
    if (!pik_status.ok()) {
      // stop at corrupted key
      if (assert_valid_internal_key_) {
        return pik_status;
      }
      break;
    } else if (first_key) {
      // If user-defined timestamp is enabled, we expect both user key and
      // timestamps are equal, as a sanity check.
      assert(user_comparator_->Equal(ikey.user_key, orig_ikey.user_key));
      first_key = false;
    } else if (!user_comparator_->EqualWithoutTimestamp(ikey.user_key,
                                                        orig_ikey.user_key) ||
               (ts_sz > 0 &&
                !user_comparator_->Equal(ikey.user_key, orig_ikey.user_key) &&
                !gc_eligible(orig_ikey.user_key))) {
      // 1) hit a different user key, or
      // 2) user-defined timestamp is enabled, and hit an older timestamp of the
      // user key while orig_ikey (the newest collected operand, or the first
      // key seen if no operand is collected yet) is NOT eligible for GC,
      // then stop right here. Combining the two versions would hide the older
      // one from reads at a timestamp between the two. For example, with
      // full_history_ts_low 5, a merge operand at timestamp 6 must not absorb
      // one at timestamp 3, because a read at timestamp 5 must see only the
      // operand at 3.
      hit_the_next_user_key = true;
      break;
    } else if (stop_before > 0 && ikey.sequence <= stop_before &&
               LIKELY(snapshot_checker_ == nullptr ||
                      snapshot_checker_->CheckInSnapshot(ikey.sequence,
                                                         stop_before) !=
                          SnapshotCheckerResult::kNotInSnapshot)) {
      // hit an entry that's possibly visible by the previous snapshot, can't
      // touch that
      break;
    }

    // At this point we are guaranteed that we need to process this key.

    assert(IsValueType(ikey.type));
    if (!IsMergeOperandType(ikey.type)) {
      // hit a put/delete/single delete
      //   => merge the put value or a nullptr with operands_
      //   => store result in operands_.back() (and update keys_.back())
      //   => change the entry type for keys_.back()
      // We are done! Success!

      // If there are no operands, just return the Status::OK(). That will cause
      // the compaction iterator to write out the key we're currently at, which
      // is the put/delete we just encountered.
      if (keys_.empty()) {
        return s;
      }

      // TODO: if we're in compaction and it's a put, it would be nice to run
      // compaction filter on it.
      std::string merge_result;
      ValueType merge_result_type = kTypeValue;
      MergeOperator::OpFailureScope op_failure_scope =
          MergeOperator::OpFailureScope::kDefault;

      if (range_del_agg &&
          range_del_agg->ShouldDelete(
              ikey, RangeDelPositioningMode::kForwardTraversal)) {
        if (ts_sz > 0 && !gc_eligible(ikey.user_key)) {
          // With user-defined timestamps, a base value not eligible for GC can
          // be neither dropped nor merged in. The tombstone may hide it from
          // every read (same timestamp, newer sequence number) or only from
          // reads at newer timestamps, and ShouldDelete() cannot tell which.
          // Output only the operands and leave iter at the base value, as for
          // kMustMerge below, so that CompactionIterator writes it separately.
          return Status::MergeInProgress();
        }
        s = TimedFullMerge(
            user_merge_operator_, merge_operator_supports_entity_operands_,
            ikey.user_key, kNoBaseValue, merge_context_, logger_, stats_,
            clock_,
            /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
            /* result_operand */ nullptr, &merge_result_type);
      } else if (ikey.type == kTypeValue) {
        s = TimedFullMerge(
            user_merge_operator_, merge_operator_supports_entity_operands_,
            ikey.user_key, kPlainBaseValue, iter->value(), merge_context_,
            logger_, stats_, clock_,
            /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
            /* result_operand */ nullptr, &merge_result_type);
      } else if (ikey.type == kTypeValuePreferredSeqno) {
        // When a TimedPut is merged with some merge operands, its original
        // write time info is obsolete and removed, and the merge result is a
        // kTypeValue.
        Slice unpacked_value = ParsePackedValueForValue(iter->value());
        s = TimedFullMerge(
            user_merge_operator_, merge_operator_supports_entity_operands_,
            ikey.user_key, kPlainBaseValue, unpacked_value, merge_context_,
            logger_, stats_, clock_,
            /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
            /* result_operand */ nullptr, &merge_result_type);

      } else if (ikey.type == kTypeBlobIndex) {
        BlobIndex blob_index;

        s = blob_index.DecodeFrom(iter->value());
        if (!s.ok()) {
          return s;
        }

        FilePrefetchBuffer* prefetch_buffer =
            prefetch_buffers ? prefetch_buffers->GetOrCreatePrefetchBuffer(
                                   blob_index.file_number())
                             : nullptr;

        uint64_t bytes_read = 0;

        assert(blob_fetcher);

        PinnableSlice blob_value;
        s = blob_fetcher->FetchBlob(ikey.user_key, blob_index, prefetch_buffer,
                                    &blob_value, &bytes_read);
        if (!s.ok()) {
          return s;
        }

        if (c_iter_stats) {
          ++c_iter_stats->num_blobs_read;
          c_iter_stats->total_blob_bytes_read += bytes_read;
        }

        s = TimedFullMerge(
            user_merge_operator_, merge_operator_supports_entity_operands_,
            ikey.user_key, kPlainBaseValue, blob_value, merge_context_, logger_,
            stats_, clock_,
            /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
            /* result_operand */ nullptr, &merge_result_type);
      } else if (ikey.type == kTypeWideColumnEntity) {
        // Resolve V2 entity blob columns if present, since TimedFullMerge
        // only supports V1 format.
        std::string resolved_entity;
        Slice effective_entity;
        s = WideColumnSerialization::ResolveEntityForMerge(
            iter->value(), ikey.user_key, blob_fetcher, prefetch_buffers,
            resolved_entity, effective_entity);
        if (s.ok()) {
          s = TimedFullMerge(user_merge_operator_,
                             merge_operator_supports_entity_operands_,
                             ikey.user_key, kWideBaseValue, effective_entity,
                             merge_context_, logger_, stats_, clock_,
                             /* update_num_ops_stats */ false,
                             &op_failure_scope, &merge_result,
                             /* result_operand */ nullptr, &merge_result_type);
        }
      } else {
        s = TimedFullMerge(
            user_merge_operator_, merge_operator_supports_entity_operands_,
            ikey.user_key, kNoBaseValue, merge_context_, logger_, stats_,
            clock_,
            /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
            /* result_operand */ nullptr, &merge_result_type);
      }

      // We store the result in keys_.back() and operands_.back()
      // if nothing went wrong (i.e.: no operand corruption on disk)
      if (s.ok()) {
        outcome_ = Outcome::kFull;
        // The original key encountered
        original_key = std::move(keys_.back());

        assert(merge_result_type == kTypeValue ||
               merge_result_type == kTypeWideColumnEntity);
        orig_ikey.type = merge_result_type;
        UpdateInternalKey(&original_key, orig_ikey.sequence, orig_ikey.type);

        keys_.clear();
        merge_context_.Clear();
        keys_.emplace_front(std::move(original_key));
        merge_context_.PushOperand(merge_result);

        // move iter to the next entry
        iter->Next();
      } else if (op_failure_scope ==
                 MergeOperator::OpFailureScope::kMustMerge) {
        // Change to `Status::MergeInProgress()` to denote output consists of
        // merge operands only. Leave `iter` at the non-merge entry so it will
        // be output after.
        s = Status::MergeInProgress();
      }
      return s;
    } else {
      // hit a merge
      //   => if there is a compaction filter, apply it.
      //   => check for range tombstones covering the operand
      //   => merge the operand into the front of the operands_ list
      //      if not filtered
      //   => then continue because we haven't yet seen a Put/Delete.
      //
      // Keep queuing keys and operands until we either meet a put / delete
      // request or later did a partial merge.

      Slice value_slice = iter->value();
      // add an operand to the list if:
      // 1) it's included in one of the snapshots. in that case we *must* write
      // it out, no matter what compaction filter says
      // 2) it's not filtered by a compaction filter
      CompactionFilter::Decision filter = CompactionFilter::Decision::kKeep;
      if (compaction_filter_ != nullptr &&
          merge_order_ != CompactionFilter::MergeOrder::kMergeBeforeFilter &&
          ikey.sequence > latest_snapshot_) {
        s = FilterMerge(orig_ikey.user_key, ikey.type, value_slice, &filter);
        if (!s.ok()) {
          return s;
        }
      }
      // FIXME: should also check for kRemove here
      // With user-defined timestamps, drop an operand covered by a range
      // tombstone only if it is below full_history_ts_low (eligible for GC), as
      // CompactionIterator does for point keys: a read at a timestamp after the
      // operand's and before the tombstone's must still see the operand. If
      // full_history_ts_low is unset, gc_eligible() returns false, so this
      // range tombstone check drops no operand.
      if (filter != CompactionFilter::Decision::kRemoveAndSkipUntil &&
          range_del_agg != nullptr &&
          (ts_sz == 0 || gc_eligible(ikey.user_key)) &&
          range_del_agg->ShouldDelete(
              iter->key(), RangeDelPositioningMode::kForwardTraversal)) {
        filter = CompactionFilter::Decision::kRemove;
      }
      if (filter == CompactionFilter::Decision::kKeep ||
          filter == CompactionFilter::Decision::kChangeValue ||
          filter == CompactionFilter::Decision::kChangeWideColumnEntity) {
        aggregate_eligible_ &= OperandEligible(ikey.sequence);
        if (original_key_is_iter) {
          // this is just an optimization that saves us one memcpy
          keys_.emplace_front(original_key);
        } else {
          keys_.emplace_front(iter->key().ToString());
        }
        if (keys_.size() == 1) {
          // we need to re-anchor the orig_ikey because it was anchored by
          // original_key before
          pik_status =
              ParseInternalKey(keys_.back(), &orig_ikey, allow_data_in_errors);
          pik_status.PermitUncheckedError();
          assert(pik_status.ok());
        } else if (ts_sz > 0 && !operands_have_different_ts &&
                   !user_comparator_->Equal(ikey.user_key,
                                            orig_ikey.user_key)) {
          operands_have_different_ts = true;
        }
        if (filter == CompactionFilter::Decision::kKeep) {
          merge_context_.PushOperand(
              ikey.type, value_slice,
              iter->IsValuePinned() /* operand_pinned */);
        } else {
          assert(filter == CompactionFilter::Decision::kChangeValue ||
                 filter == CompactionFilter::Decision::kChangeWideColumnEntity);
          // Compaction filter asked us to change the operand from value_slice
          // to compaction_filter_value_, which can also change its type.
          if (compaction_filter_value_type_ != ikey.type) {
            UpdateInternalKey(&keys_.front(), ikey.sequence,
                              compaction_filter_value_type_);
          }
          merge_context_.PushOperand(compaction_filter_value_type_,
                                     compaction_filter_value_,
                                     false /* operand_pinned */);
        }
      } else if (filter == CompactionFilter::Decision::kRemoveAndSkipUntil) {
        // Compaction filter asked us to remove this key altogether
        // (not just this operand), along with some keys following it.
        keys_.clear();
        merge_context_.Clear();
        has_compaction_filter_skip_until_ = true;
        return s;
      }
    }
  }

  // The loop above never collects operands with different timestamps when the
  // newest one is not eligible for GC, so this check only guards that
  // invariant. It covers merges that end without a base value; a merge with a
  // base value returns from inside the loop. All builds log an error, and debug
  // builds then abort. Operands with the same timestamp are always safe to
  // combine.
  if (operands_have_different_ts && !gc_eligible(orig_ikey.user_key)) {
    ROCKS_LOG_ERROR(logger_, "ts_sz=%d, %d merge operands",
                    static_cast<int>(ts_sz),
                    static_cast<int>(merge_context_.GetNumOperands()));
    assert(false);
  }

  if (merge_context_.GetNumOperands() == 0) {
    // we filtered out all the merge operands
    return s;
  }

  // We are sure we have seen this key's entire history if:
  // at_bottom == true (this does not necessarily mean it is the bottommost
  // layer, but rather that we are confident the key does not appear on any of
  // the lower layers, at_bottom == false doesn't mean it does appear, just
  // that we can't be sure, see Compaction::IsBottommostLevel for details)
  // AND
  // we have either encountered another key or end of key history on this
  // layer.
  // Note that if user-defined timestamp is enabled, we need some extra caution
  // here: if full_history_ts_low is nullptr, or it's not null but the timestamp
  // of the newest collected operand is greater than or equal to
  // full_history_ts_low, it means this key cannot be dropped. We may not have
  // seen the beginning of the key. The reason is that hit_the_next_user_key is
  // also set when the loop stops at an older timestamp of the same user key, so
  // the loop may not have seen the oldest version.
  //
  // This check is a deliberate compromise. For a key that is not eligible for
  // GC, the loop stops at any older timestamp. So when the loop reached a
  // different user key or the end of input, every collected operand has one
  // timestamp, and a full merge would also be safe. This check does not allow
  // it, because hit_the_next_user_key does not say why the loop stopped. The
  // cost: at the bottommost level, a key whose operands in this compaction
  // input all have one timestamp at or above full_history_ts_low stays a merge
  // operand with no base value. Every read of that key then runs a full merge,
  // until a bottommost compaction runs after full_history_ts_low moves past the
  // timestamp. Allowing that full merge would also change the output for UDT
  // users who never set full_history_ts_low.
  //
  // When these conditions are true we are able to merge all the keys
  // using full merge.
  //
  // For these cases we are not sure about, we simply miss the opportunity
  // to combine the keys. Since VersionSet::SetupOtherInputs() always makes
  // sure that all merge-operands on the same level get compacted together,
  // this will simply lead to these merge operands moving to the next level.
  bool surely_seen_the_beginning =
      (hit_the_next_user_key || !iter->Valid()) && at_bottom &&
      (ts_sz == 0 || gc_eligible(orig_ikey.user_key));
  if (surely_seen_the_beginning) {
    // do a final merge with nullptr as the existing value and say
    // bye to the merge type (it's now converted to a Put)
    assert(IsMergeOperandType(orig_ikey.type));
    assert(merge_context_.GetNumOperands() >= 1);
    assert(merge_context_.GetNumOperands() == keys_.size());
    std::string merge_result;
    ValueType merge_result_type = kTypeValue;
    MergeOperator::OpFailureScope op_failure_scope =
        MergeOperator::OpFailureScope::kDefault;
    s = TimedFullMerge(
        user_merge_operator_, merge_operator_supports_entity_operands_,
        orig_ikey.user_key, kNoBaseValue, merge_context_, logger_, stats_,
        clock_,
        /* update_num_ops_stats */ false, &op_failure_scope, &merge_result,
        /* result_operand */ nullptr, &merge_result_type);
    if (s.ok()) {
      outcome_ = Outcome::kFull;
      // The original key encountered
      // We are certain that keys_ is not empty here (see assertions couple of
      // lines before).
      original_key = std::move(keys_.back());

      assert(merge_result_type == kTypeValue ||
             merge_result_type == kTypeWideColumnEntity);
      orig_ikey.type = merge_result_type;
      UpdateInternalKey(&original_key, orig_ikey.sequence, orig_ikey.type);

      keys_.clear();
      merge_context_.Clear();
      keys_.emplace_front(std::move(original_key));
      merge_context_.PushOperand(merge_result);
    } else if (op_failure_scope == MergeOperator::OpFailureScope::kMustMerge) {
      // Change to `Status::MergeInProgress()` to denote output consists of
      // merge operands only.
      s = Status::MergeInProgress();
    }
  } else {
    // We haven't seen the beginning of the key nor a Put/Delete.
    // Attempt to use the user's associative merge function to
    // merge the stacked merge operands into a single operand.
    s = Status::MergeInProgress();
    if (merge_context_.GetNumOperands() >= 2 ||
        (allow_single_operand_ && merge_context_.GetNumOperands() == 1)) {
      bool merge_success = false;
      std::string merge_result;
      ValueType merge_result_type = kTypeMerge;
      // Plain operands with a merge operator that does not support entity
      // operands are merged here. The entity code is in a separate function,
      // so it adds no work to this path.
      const bool plain_merge = !merge_operator_supports_entity_operands_ &&
                               !merge_context_.HasEntityOperand();
      if (LIKELY(plain_merge)) {
        StopWatchNano timer(clock_, stats_ != nullptr);
        PERF_TIMER_GUARD(merge_operator_time_nanos);
        merge_success = user_merge_operator_->PartialMergeMulti(
            orig_ikey.user_key,
            std::deque<Slice>(merge_context_.GetOperands().begin(),
                              merge_context_.GetOperands().end()),
            &merge_result, logger_);
        RecordTick(stats_, MERGE_OPERATION_TOTAL_TIME,
                   stats_ ? timer.ElapsedNanosSafe() : 0);
      } else if (merge_operator_supports_entity_operands_) {
        merge_success = PartialMergeTypedOperands(
            orig_ikey.user_key, &merge_result, &merge_result_type);
      }
      // Otherwise the merge operator cannot read the entity operands, so they
      // stay unmerged.
      if (merge_success) {
        // Merging of operands (associative merge) was successful.
        // Replace operands with the merge result
        if (UNLIKELY(merge_result.size() >
                     std::numeric_limits<uint32_t>::max())) {
          s = Status::Corruption("PartialMerge result exceeds 4GB limit");
          return s;
        }
        outcome_ = Outcome::kPartial;
        merge_context_.Clear();
        merge_context_.PushOperand(merge_result_type, merge_result,
                                   false /* operand_pinned */);
        keys_.erase(keys_.begin(), keys_.end() - 1);
        if (UNLIKELY(!plain_merge)) {
          // The result keeps the newest operand's key, but its type follows
          // the result. In a plain merge, both are plain.
          UpdateInternalKey(&keys_.back(), orig_ikey.sequence,
                            merge_result_type);
        }
      }
    }
  }

  return s;
}

bool MergeHelper::PartialMergeTypedOperands(const Slice& user_key,
                                            std::string* result,
                                            ValueType* result_type) {
  assert(merge_operator_supports_entity_operands_);
  assert(result);
  assert(result_type);

  bool merge_success = false;
  StopWatchNano timer(clock_, stats_ != nullptr);
  PERF_TIMER_GUARD(merge_operator_time_nanos);

  std::vector<MergeOperator::MergeOperand> decoded_operands;
  // A decode failure keeps the operands unmerged. The full merge that reads
  // them later reports the corruption.
  const Status decode_status =
      DecodeOperands(merge_context_.GetOperands(),
                     merge_context_.GetOperandTypes(), &decoded_operands);
  if (!decode_status.ok()) {
    ROCKS_LOG_WARN(logger_, "Cannot decode entity merge operand: %s",
                   decode_status.ToString().c_str());
  } else {
    std::variant<std::string, MergeOperator::MergeOperationOutputV4::NewColumns>
        new_value;
    merge_success = user_merge_operator_->PartialMergeMultiV2(
        user_key, decoded_operands, &new_value, logger_);
    if (merge_success) {
      if (std::holds_alternative<std::string>(new_value)) {
        *result = std::move(std::get<std::string>(new_value));
        *result_type = kTypeMerge;
      } else {
        auto& new_columns =
            std::get<MergeOperator::MergeOperationOutputV4::NewColumns>(
                new_value);
        // A serialization failure (for example, two columns with the same
        // name) keeps the operands unmerged.
        const Status serialize_status =
            SerializeNewColumns(new_columns, result);
        if (!serialize_status.ok()) {
          ROCKS_LOG_WARN(logger_, "Cannot serialize partial merge result: %s",
                         serialize_status.ToString().c_str());
          merge_success = false;
        }
        *result_type = kTypeMergeEntity;
      }
    }
  }

  RecordTick(stats_, MERGE_OPERATION_TOTAL_TIME,
             stats_ ? timer.ElapsedNanosSafe() : 0);
  return merge_success;
}

MergeOutputIterator::MergeOutputIterator(const MergeHelper* merge_helper)
    : merge_helper_(merge_helper) {
  it_keys_ = merge_helper_->keys().rend();
  it_values_ = merge_helper_->values().rend();
}

void MergeOutputIterator::SeekToFirst() {
  const auto& keys = merge_helper_->keys();
  const auto& values = merge_helper_->values();
  assert(keys.size() == values.size());
  it_keys_ = keys.rbegin();
  it_values_ = values.rbegin();
}

void MergeOutputIterator::Next() {
  ++it_keys_;
  ++it_values_;
}

Status MergeHelper::FilterMerge(const Slice& user_key, ValueType type,
                                const Slice& value_slice,
                                CompactionFilter::Decision* decision) {
  assert(decision);
  assert(IsMergeOperandType(type));
  assert(compaction_filter_ != nullptr);
  if (stats_ != nullptr && ShouldReportDetailedTime(env_, stats_)) {
    filter_timer_.Start();
  }
  compaction_filter_value_.clear();
  compaction_filter_value_type_ = kTypeMerge;
  compaction_filter_skip_until_.Clear();

  Status s;
  CompactionFilter::Decision ret = CompactionFilter::Decision::kKeep;
  if (type == kTypeMerge) {
    ret = compaction_filter_->FilterV4(
        level_, user_key, CompactionFilter::ValueType::kMergeOperand,
        &value_slice, /* existing_columns */ nullptr, &compaction_filter_value_,
        /* new_columns */ nullptr, compaction_filter_skip_until_.rep(),
        /* blob_resolver */ nullptr);
    if (ret == CompactionFilter::Decision::kChangeWideColumnEntity) {
      // A plain operand gets no new_columns output, so it cannot become an
      // entity. The operand is dropped, as for kRemove.
      ret = CompactionFilter::Decision::kRemove;
    }
  } else {
    WideColumns existing_columns;
    s = WideColumnSerialization::DeserializeSimple(value_slice,
                                                   existing_columns);
    if (s.ok()) {
      std::vector<std::pair<std::string, std::string>> new_columns;
      ret = compaction_filter_->FilterV4(
          level_, user_key, CompactionFilter::ValueType::kMergeOperandEntity,
          /* existing_value */ nullptr, &existing_columns,
          &compaction_filter_value_, &new_columns,
          compaction_filter_skip_until_.rep(), /* blob_resolver */ nullptr);
      if (ret == CompactionFilter::Decision::kChangeWideColumnEntity) {
        s = SerializeNewColumns(new_columns, &compaction_filter_value_);
        compaction_filter_value_type_ = kTypeMergeEntity;
      }
    }
  }

  // A changed operand can reach a table builder or a memtable as is, when no
  // merge combines it with other operands. Both store a value length in 32
  // bits, so reject a larger operand here, as CompactionIterator does for a
  // compaction filter result of a point key.
  if (s.ok() &&
      (ret == CompactionFilter::Decision::kChangeValue ||
       ret == CompactionFilter::Decision::kChangeWideColumnEntity) &&
      UNLIKELY(compaction_filter_value_.size() >
               std::numeric_limits<uint32_t>::max())) {
    s = Status::Corruption(
        "CompactionFilter result value size exceeds 4GB limit");
  }

  if (ret == CompactionFilter::Decision::kRemoveAndSkipUntil) {
    if (user_comparator_->Compare(*compaction_filter_skip_until_.rep(),
                                  user_key) <= 0) {
      // Invalid skip_until returned from compaction filter.
      // Keep the key as per FilterV2/V3/V4 documentation.
      ret = CompactionFilter::Decision::kKeep;
    } else {
      compaction_filter_skip_until_.ConvertFromUserKey(kMaxSequenceNumber,
                                                       kValueTypeForSeek);
    }
  }
  if (stats_ != nullptr && ShouldReportDetailedTime(env_, stats_)) {
    total_filter_time_ += filter_timer_.ElapsedNanosSafe();
  }
  *decision = ret;
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
