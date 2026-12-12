//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <map>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "rocksdb/merge_operator.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {
namespace test {

// A merge operator for tests of entity merge operands (merge operands whose
// value is a wide-column entity).
//
// The merge result is a set of columns where the newest write of each column
// wins:
// - A plain base value or a plain operand sets the default column (the
//   column with the empty name).
// - An entity base value or an entity operand sets each of its columns.
//
// The result is a plain value if the base value and every operand are plain,
// and an entity otherwise. For example, a base entity {a: 1, b: 2}, then a
// plain operand "x", then an entity operand {b: 3} give the entity
// {"": x, a: 1, b: 3}.
//
// Partial merges combine operands in the same way, so the result can be
// applied to any base value later: plain operands only give the newest
// plain operand, and any entity operand gives an entity operand.
class ColumnUpsertMergeOperator : public MergeOperator {
 public:
  const char* Name() const override { return "ColumnUpsertMergeOperator"; }

  bool SupportsEntityOperands() const override { return true; }

  bool FullMergeV4(const MergeOperationInputV4& merge_in,
                   MergeOperationOutputV4* merge_out) const override {
    std::map<std::string, std::string> columns;
    bool is_entity = false;
    if (const Slice* value = std::get_if<Slice>(&merge_in.existing_value)) {
      columns[""] = value->ToString();
    } else if (const WideColumns* existing =
                   std::get_if<WideColumns>(&merge_in.existing_value)) {
      is_entity = true;
      Upsert(*existing, &columns);
    }
    is_entity |= Apply(merge_in.operand_list, &columns);

    if (!is_entity) {
      merge_out->new_value = columns[""];
      return true;
    }
    merge_out->new_value = ToNewColumns(columns);
    return true;
  }

  bool PartialMergeMultiV2(
      const Slice& /* key */, const std::vector<MergeOperand>& operand_list,
      std::variant<std::string, MergeOperationOutputV4::NewColumns>* new_value,
      Logger* /* logger */) const override {
    std::map<std::string, std::string> columns;
    if (!Apply(operand_list, &columns)) {
      *new_value = columns[""];
      return true;
    }
    *new_value = ToNewColumns(columns);
    return true;
  }

 private:
  static void Upsert(const WideColumns& from,
                     std::map<std::string, std::string>* columns) {
    for (const auto& column : from) {
      (*columns)[column.name().ToString()] = column.value().ToString();
    }
  }

  // Applies `operands` to `columns`. Returns true if any operand is an
  // entity.
  static bool Apply(const std::vector<MergeOperand>& operands,
                    std::map<std::string, std::string>* columns) {
    bool has_entity = false;
    for (const auto& operand : operands) {
      if (const Slice* plain = std::get_if<Slice>(&operand)) {
        (*columns)[""] = plain->ToString();
      } else {
        has_entity = true;
        Upsert(std::get<WideColumns>(operand), columns);
      }
    }
    return has_entity;
  }

  static MergeOperationOutputV4::NewColumns ToNewColumns(
      const std::map<std::string, std::string>& columns) {
    MergeOperationOutputV4::NewColumns new_columns;
    new_columns.reserve(columns.size());
    for (const auto& column : columns) {
      new_columns.emplace_back(column.first, column.second);
    }
    return new_columns;
  }
};

// A merge operator for tests that returns one of its operands as the merge
// result (MergeOperationOutputV4::ExistingOperand), chosen by `index`. A
// negative index counts from the newest operand (-1 is the newest). Partial
// merges always keep the operands.
class PickOperandMergeOperator : public MergeOperator {
 public:
  explicit PickOperandMergeOperator(int index) : index_(index) {}

  const char* Name() const override { return "PickOperandMergeOperator"; }

  bool SupportsEntityOperands() const override { return true; }

  bool FullMergeV4(const MergeOperationInputV4& merge_in,
                   MergeOperationOutputV4* merge_out) const override {
    const int size = static_cast<int>(merge_in.operand_list.size());
    const int index = index_ < 0 ? size + index_ : index_;
    merge_out->new_value =
        MergeOperationOutputV4::ExistingOperand{static_cast<size_t>(index)};
    return true;
  }

  bool PartialMergeMultiV2(
      const Slice& /* key */, const std::vector<MergeOperand>& /* operands */,
      std::variant<std::string, MergeOperationOutputV4::NewColumns>*
      /* new_value */,
      Logger* /* logger */) const override {
    return false;
  }

 private:
  const int index_;
};

}  // namespace test
}  // namespace ROCKSDB_NAMESPACE
