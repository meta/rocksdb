//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#ifdef GFLAGS

#include "db_stress_tool/db_stress_wide_merge_operator.h"

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "db/wide/wide_columns_helper.h"
#include "db_stress_tool/db_stress_common.h"
#include "rocksdb/wide_columns.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {

namespace {

MergeOperator::MergeOperationOutputV3::NewColumns ToNewColumns(
    const WideColumns& columns) {
  MergeOperator::MergeOperationOutputV3::NewColumns new_columns;
  new_columns.reserve(columns.size());
  for (const auto& column : columns) {
    new_columns.emplace_back(column.name().ToString(),
                             column.value().ToString());
  }
  return new_columns;
}

bool IsWideColumnValueBase(uint32_t value_base) {
  return FLAGS_use_put_entity_one_in > 0 &&
         (value_base % FLAGS_use_put_entity_one_in) == 0;
}

}  // namespace

bool IsWellFormedStressEntity(const Slice& key, const WideColumns& columns) {
  return VerifyWideColumns(columns) &&
         IsWellFormedStressValueForKey(
             key, WideColumnsHelper::GetDefaultColumn(columns)) &&
         IsWideColumnValueBase(
             GetValueBase(WideColumnsHelper::GetDefaultColumn(columns)));
}

namespace {

// Checks one merge operand. A plain operand must be a stress value for its key
// (see IsWellFormedStressValueForKey()). An entity operand must pass
// IsWellFormedStressEntity().
bool CheckOperand(const Slice& key, const MergeOperator::MergeOperand& operand,
                  size_t index, const char* caller) {
  bool ok = false;
  std::string hex;
  if (const Slice* plain = std::get_if<Slice>(&operand)) {
    ok = IsWellFormedStressValueForKey(key, *plain);
    if (!ok) {
      hex = plain->ToString(/* hex */ true);
    }
  } else {
    const WideColumns& columns = std::get<WideColumns>(operand);
    ok = IsWellFormedStressEntity(key, columns);
    if (!ok) {
      hex = WideColumnsToHex(columns);
    }
  }
  if (!ok) {
    fprintf(stderr, "%s: malformed %s merge operand %zu for key %s: %s\n",
            caller, std::holds_alternative<Slice>(operand) ? "plain" : "entity",
            index, key.ToString(/* hex */ true).c_str(), hex.c_str());
  }
  return ok;
}

// Checks every operand and counts the entity operands.
bool CheckOperands(const Slice& key,
                   const std::vector<MergeOperator::MergeOperand>& operands,
                   const char* caller, std::atomic<uint64_t>* entity_count) {
  for (size_t i = 0; i < operands.size(); ++i) {
    if (!CheckOperand(key, operands[i], i, caller)) {
      return false;
    }
    if (entity_count != nullptr &&
        std::holds_alternative<WideColumns>(operands[i])) {
      DbStressEntityMergeCounters::Add(*entity_count);
    }
  }
  return true;
}

}  // namespace

bool DBStressWideMergeOperator::FullMergeV3(
    const MergeOperationInputV3& merge_in,
    MergeOperationOutputV3* merge_out) const {
  assert(!merge_in.operand_list.empty());
  assert(merge_out);

  const Slice& latest = merge_in.operand_list.back();

  if (latest.size() < sizeof(uint32_t)) {
    return false;
  }

  const uint32_t value_base = GetValueBase(latest);

  if (!IsWideColumnValueBase(value_base)) {
    merge_out->new_value = latest;
    return true;
  }

  merge_out->new_value = ToNewColumns(GenerateWideColumns(value_base, latest));

  return true;
}

bool DBStressWideMergeOperator::SupportsEntityOperands() const {
  return FLAGS_use_merge_entity;
}

bool DBStressWideMergeOperator::FullMergeV4(
    const MergeOperationInputV4& merge_in,
    MergeOperationOutputV4* merge_out) const {
  assert(!merge_in.operand_list.empty());
  assert(merge_out);

  DbStressEntityMergeCounters& counters = GetDbStressEntityMergeCounters();
  DbStressEntityMergeCounters::Add(counters.full_merge_calls);

  if (!CheckOperands(merge_in.key, merge_in.operand_list, "FullMergeV4",
                     &counters.full_merge_entity_operands)) {
    return false;
  }
  if (const WideColumns* existing =
          std::get_if<WideColumns>(&merge_in.existing_value)) {
    // A base entity must pass the same check as an entity operand.
    if (!IsWellFormedStressEntity(merge_in.key, *existing)) {
      fprintf(stderr, "FullMergeV4: malformed base entity for key %s: %s\n",
              merge_in.key.ToString(/* hex */ true).c_str(),
              WideColumnsToHex(*existing).c_str());
      return false;
    }
  } else if (const Slice* existing_plain =
                 std::get_if<Slice>(&merge_in.existing_value)) {
    // A plain base value must be a stress value for its key too.
    // test_ingest_standalone_range_deletion ingests empty values under Key(),
    // so an empty value is accepted for such keys. The batched-ops test never
    // writes an empty value, so it is rejected for its keys.
    const bool allowed_empty =
        existing_plain->empty() && !IsBatchedOpsKey(merge_in.key);
    if (!allowed_empty &&
        !IsWellFormedStressValueForKey(merge_in.key, *existing_plain)) {
      fprintf(stderr,
              "FullMergeV4: malformed plain base value for key %s: %s\n",
              merge_in.key.ToString(/* hex */ true).c_str(),
              existing_plain->ToString(/* hex */ true).c_str());
      return false;
    }
  }

  // The newest operand wins. Returning it as an existing operand and copying
  // it give the same result; pick one at random to cover both paths.
  const size_t last = merge_in.operand_list.size() - 1;
  const MergeOperand& latest = merge_in.operand_list.back();
  Random* const rand = Random::GetTLSInstance();

  if (const WideColumns* columns = std::get_if<WideColumns>(&latest)) {
    if (rand->OneIn(2)) {
      merge_out->new_value = MergeOperationOutputV4::ExistingOperand{last};
      DbStressEntityMergeCounters::Add(
          counters.full_merge_existing_operand_results);
    } else {
      merge_out->new_value = ToNewColumns(*columns);
    }
    return true;
  }

  // A plain operand gives the same result as in FullMergeV3(). A plain operand
  // with a wide-column value base (a plain Merge write of such a value base,
  // see GetWideColumnMergeKind()) becomes an entity.
  const Slice& plain = std::get<Slice>(latest);
  const uint32_t value_base = GetValueBase(plain);
  if (IsWideColumnValueBase(value_base)) {
    merge_out->new_value = ToNewColumns(GenerateWideColumns(value_base, plain));
    DbStressEntityMergeCounters::Add(counters.full_merge_plain_to_entity);
  } else if (rand->OneIn(2)) {
    merge_out->new_value = MergeOperationOutputV4::ExistingOperand{last};
    DbStressEntityMergeCounters::Add(
        counters.full_merge_existing_operand_results);
  } else {
    merge_out->new_value = plain.ToString();
  }
  return true;
}

bool DBStressWideMergeOperator::PartialMergeMultiV2(
    const Slice& key, const std::vector<MergeOperand>& operand_list,
    std::variant<std::string, MergeOperationOutputV4::NewColumns>* new_value,
    Logger* /* logger */) const {
  assert(!operand_list.empty());
  assert(new_value);

  DbStressEntityMergeCounters& counters = GetDbStressEntityMergeCounters();
  DbStressEntityMergeCounters::Add(counters.partial_merge_calls);

  // Returning false would only keep the operands, and the bad operand could
  // then be overwritten or dropped before a full merge reports it, so a failed
  // check aborts here.
  if (!CheckOperands(key, operand_list, "PartialMergeMultiV2",
                     /* entity_count */ nullptr)) {
    std::abort();
  }

  // Sometimes keep the operands, to cover the uncombined output path.
  if (Random::GetTLSInstance()->OneIn(4)) {
    return false;
  }

  // The newest operand wins, in its own form. A plain operand with a
  // wide-column value base sometimes gives its entity form instead:
  // FullMergeV4() turns either form into the same entity. This covers a
  // partial merge result whose type differs from the newest operand's type.
  const MergeOperand& latest = operand_list.back();
  if (const WideColumns* columns = std::get_if<WideColumns>(&latest)) {
    *new_value = ToNewColumns(*columns);
    DbStressEntityMergeCounters::Add(counters.partial_merge_entity_results);
    return true;
  }
  const Slice& plain = std::get<Slice>(latest);
  const uint32_t value_base = GetValueBase(plain);
  if (IsWideColumnValueBase(value_base) && Random::GetTLSInstance()->OneIn(2)) {
    *new_value = ToNewColumns(GenerateWideColumns(value_base, plain));
    DbStressEntityMergeCounters::Add(counters.partial_merge_entity_results);
    DbStressEntityMergeCounters::Add(counters.partial_merge_plain_to_entity);
    return true;
  }
  *new_value = plain.ToString();
  return true;
}

void DbStressEntityMergeCounters::AddWrites(WideColumnMergeKind kind,
                                            uint64_t count) {
  if (kind == WideColumnMergeKind::kMergeEntity) {
    merge_entity_writes.fetch_add(count, std::memory_order_relaxed);
  } else if (kind == WideColumnMergeKind::kMerge) {
    wide_value_merge_writes.fetch_add(count, std::memory_order_relaxed);
  }
}

void DbStressEntityMergeCounters::Print() const {
  fprintf(stdout,
          "Entity merge: writes=%" PRIu64 " wide_value_merge_writes=%" PRIu64
          " full_merges=%" PRIu64 " full_merge_entity_operands=%" PRIu64
          " full_merge_existing_operand_results=%" PRIu64
          " full_merge_plain_to_entity=%" PRIu64 " partial_merges=%" PRIu64
          " partial_merge_entity_results=%" PRIu64
          " partial_merge_plain_to_entity=%" PRIu64
          " filter_entity_operands=%" PRIu64
          " filter_entity_operand_changes=%" PRIu64
          " get_merge_operands_fallbacks=%" PRIu64 "\n",
          merge_entity_writes.load(std::memory_order_relaxed),
          wide_value_merge_writes.load(std::memory_order_relaxed),
          full_merge_calls.load(std::memory_order_relaxed),
          full_merge_entity_operands.load(std::memory_order_relaxed),
          full_merge_existing_operand_results.load(std::memory_order_relaxed),
          full_merge_plain_to_entity.load(std::memory_order_relaxed),
          partial_merge_calls.load(std::memory_order_relaxed),
          partial_merge_entity_results.load(std::memory_order_relaxed),
          partial_merge_plain_to_entity.load(std::memory_order_relaxed),
          filter_entity_operands.load(std::memory_order_relaxed),
          filter_entity_operand_changes.load(std::memory_order_relaxed),
          get_merge_operands_fallbacks.load(std::memory_order_relaxed));
}

DbStressEntityMergeCounters& GetDbStressEntityMergeCounters() {
  static DbStressEntityMergeCounters counters;
  return counters;
}

}  // namespace ROCKSDB_NAMESPACE

#endif  // GFLAGS
