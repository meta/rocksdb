//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <variant>
#include <vector>

#include "rocksdb/merge_operator.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {

enum class WideColumnMergeKind;  // db_stress_common.h

// A test merge operator that implements the wide-column aware FullMergeV3
// interface. Similarly to the simple "put" type merge operators, the merge
// result is based on the last merge operand; however, the merge result can
// potentially be a wide-column entity, depending on the value base encoded into
// the merge operand and the value of the "use_put_entity_one_in" stress test
// option. Following the same rule as for writes ensures that the queries
// issued by the validation logic receive the expected results.
//
// With --use_merge_entity, the operator also accepts entity merge operands
// (DB::MergeEntity()), so RocksDB calls FullMergeV4() and
// PartialMergeMultiV2() for every merge. The newest operand still wins, and
// its form decides the result form: an entity operand gives an entity, and a
// plain operand gives the same result as in FullMergeV3(). These two
// functions also check every operand, not only the newest one, so that a
// merge operand that RocksDB passes in the wrong form or with the wrong
// content is reported. A wrong operand order shows up in the result, which
// the expected-state verification checks. In FullMergeV4() a failed check fails
// the merge: a read then reports corruption, and a flush or compaction fails.
// In PartialMergeMultiV2() a failed check aborts the process, because returning
// false there only keeps the operands.
class DBStressWideMergeOperator : public MergeOperator {
 public:
  bool FullMergeV3(const MergeOperationInputV3& merge_in,
                   MergeOperationOutputV3* merge_out) const override;

  bool SupportsEntityOperands() const override;

  bool FullMergeV4(const MergeOperationInputV4& merge_in,
                   MergeOperationOutputV4* merge_out) const override;

  bool PartialMergeMultiV2(
      const Slice& key, const std::vector<MergeOperand>& operand_list,
      std::variant<std::string, MergeOperationOutputV4::NewColumns>* new_value,
      Logger* logger) const override;

  const char* Name() const override { return "DBStressWideMergeOperator"; }
};

// Checks whether `columns` is an entity that the stress test writes for
// `key`:
// - its default column passes IsWellFormedStressValueForKey();
// - the other columns are the ones that GenerateWideColumns() gives for that
//   value;
// - its value base is a multiple of use_put_entity_one_in.
// The merge operator checks entity operands and base entities with it. The
// compaction filter checks entity operands with it.
bool IsWellFormedStressEntity(const Slice& key, const WideColumns& columns);

// Counts entity merge operand events, so the log of a --use_merge_entity run
// shows that the feature paths ran. The counts are not checked.
struct DbStressEntityMergeCounters {
  // Successful MergeEntity writes (DB::MergeEntity(), a batch write, or a
  // committed transaction), and plain Merge writes of wide-column value bases.
  std::atomic<uint64_t> merge_entity_writes{0};
  std::atomic<uint64_t> wide_value_merge_writes{0};
  // FullMergeV4() calls, the entity operands they got, and the results that
  // returned an existing operand.
  std::atomic<uint64_t> full_merge_calls{0};
  std::atomic<uint64_t> full_merge_entity_operands{0};
  std::atomic<uint64_t> full_merge_existing_operand_results{0};
  // FullMergeV4() results that turned a plain newest operand with a
  // wide-column value base into an entity.
  std::atomic<uint64_t> full_merge_plain_to_entity{0};
  // PartialMergeMultiV2() calls and the calls that gave an entity operand.
  std::atomic<uint64_t> partial_merge_calls{0};
  std::atomic<uint64_t> partial_merge_entity_results{0};
  // PartialMergeMultiV2() calls that returned the entity form of a plain
  // newest operand with a wide-column value base.
  std::atomic<uint64_t> partial_merge_plain_to_entity{0};
  // Compaction filter calls on entity operands, and the calls that replaced
  // the operand with an entity of the same columns.
  std::atomic<uint64_t> filter_entity_operands{0};
  std::atomic<uint64_t> filter_entity_operand_changes{0};
  // Keys that GetMergeOperands() verification checked with Get() instead,
  // because GetMergeOperands() returned NotSupported for an entity operand.
  std::atomic<uint64_t> get_merge_operands_fallbacks{0};

  static void Add(std::atomic<uint64_t>& counter) {
    counter.fetch_add(1, std::memory_order_relaxed);
  }

  // Counts `count` successful writes of the given kind (kNone counts
  // nothing).
  void AddWrites(WideColumnMergeKind kind, uint64_t count);

  void Print() const;
};

DbStressEntityMergeCounters& GetDbStressEntityMergeCounters();

}  // namespace ROCKSDB_NAMESPACE
