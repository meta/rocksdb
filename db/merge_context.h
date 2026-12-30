//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
#pragma once
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "db/dbformat.h"
#include "port/likely.h"
#include "rocksdb/db.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

const std::vector<Slice> empty_operand_list;

// The merge context for merging a user key.
// When doing a Get(), DB will create such a class and pass it when
// issuing Get() operation to memtables and version_set. The operands
// will be fetched from the context when issuing partial of full merge.
class MergeContext {
 public:
  GetMergeOperandsOptions* get_merge_operands_options = nullptr;

  // Clear all the operands
  void Clear() {
    if (operand_list_) {
      operand_list_->clear();
      copied_operands_->clear();
    }
    has_entity_operand_ = false;
  }

  // Push a plain merge operand (kTypeMerge)
  void PushOperand(const Slice& operand_slice, bool operand_pinned = false) {
    Initialize();
    SetDirectionBackward();

    if (operand_pinned) {
      operand_list_->push_back(operand_slice);
    } else {
      // We need to have our own copy of the operand since it's not pinned
      copied_operands_->emplace_back(
          new std::string(operand_slice.data(), operand_slice.size()));
      operand_list_->push_back(*copied_operands_->back());
    }
  }

  // Push back a plain merge operand (kTypeMerge)
  void PushOperandBack(const Slice& operand_slice,
                       bool operand_pinned = false) {
    Initialize();
    SetDirectionForward();

    if (operand_pinned) {
      operand_list_->push_back(operand_slice);
    } else {
      // We need to have our own copy of the operand since it's not pinned
      copied_operands_->emplace_back(
          new std::string(operand_slice.data(), operand_slice.size()));
      operand_list_->push_back(*copied_operands_->back());
    }
  }

  // Same as PushOperand() and PushOperandBack(), for an entity merge operand
  // (kTypeMergeEntity). Plain operands use PushOperand() and
  // PushOperandBack(), which do no type bookkeeping. So pushing a plain
  // operand costs the same as in a build without entity operands.
  void PushEntityOperand(const Slice& operand_slice, bool operand_pinned) {
    PushOperand(operand_slice, operand_pinned);
    RecordLastOperandIsEntity();
  }

  void PushEntityOperandBack(const Slice& operand_slice, bool operand_pinned) {
    PushOperandBack(operand_slice, operand_pinned);
    RecordLastOperandIsEntity();
  }

  // Pushes a merge operand of the given type (kTypeMerge or
  // kTypeMergeEntity), for callers that do not handle the types separately.
  void PushOperand(ValueType type, const Slice& operand_slice,
                   bool operand_pinned) {
    assert(IsMergeOperandType(type));
    if (type == kTypeMergeEntity) {
      PushEntityOperand(operand_slice, operand_pinned);
    } else {
      PushOperand(operand_slice, operand_pinned);
    }
  }

  // Returns true if at least one operand is an entity operand.
  bool HasEntityOperand() const { return has_entity_operand_; }

  // Returns the type of each operand (kTypeMerge or kTypeMergeEntity), in the
  // same order as GetOperands(), or nullptr if every operand is plain. The
  // returned vector is valid until the next call to this MergeContext.
  const std::vector<ValueType>* GetOperandTypes() const {
    if (!HasEntityOperand()) {
      return nullptr;
    }
    SetDirectionForward();
    entity_operands_->types.assign(operand_list_->size(), kTypeMerge);
    for (size_t position : entity_operands_->positions) {
      entity_operands_->types[position] = kTypeMergeEntity;
    }
    return &entity_operands_->types;
  }

  // return total number of operands in the list
  size_t GetNumOperands() const {
    if (!operand_list_) {
      return 0;
    }
    return operand_list_->size();
  }

  // Get the operand at the index.
  Slice GetOperand(int index) const {
    assert(operand_list_);

    SetDirectionForward();
    return (*operand_list_)[index];
  }

  // Same as GetOperandsDirectionForward
  //
  // Note that the returned reference is only good until another call
  // to this MergeContext.  If the returned value is needed for longer,
  // a copy must be made.
  const std::vector<Slice>& GetOperands() const {
    return GetOperandsDirectionForward();
  }

  // Return all the operands in the order as they were merged (passed to
  // FullMerge or FullMergeV2)
  //
  // Note that the returned reference is only good until another call
  // to this MergeContext.  If the returned value is needed for longer,
  // a copy must be made.
  const std::vector<Slice>& GetOperandsDirectionForward() const {
    if (!operand_list_) {
      return empty_operand_list;
    }

    SetDirectionForward();
    return *operand_list_;
  }

  // Return all the operands in the reversed order relative to how they were
  // merged (passed to FullMerge or FullMergeV2)
  //
  // Note that the returned reference is only good until another call
  // to this MergeContext.  If the returned value is needed for longer,
  // a copy must be made.
  const std::vector<Slice>& GetOperandsDirectionBackward() const {
    if (!operand_list_) {
      return empty_operand_list;
    }

    SetDirectionBackward();
    return *operand_list_;
  }

 private:
  void Initialize() {
    if (!operand_list_) {
      operand_list_.reset(new std::vector<Slice>());
      copied_operands_.reset(new std::vector<std::unique_ptr<std::string>>());
    }
  }

  // Records that the operand just pushed is an entity operand, at the last
  // index of operand_list_. Later pushes of either kind append to the end of
  // the list, so the index does not change. When the list is reversed,
  // ReverseEntityPositions() updates the index.
  void RecordLastOperandIsEntity() {
    if (!entity_operands_) {
      entity_operands_.reset(new EntityOperands());
    }
    if (!has_entity_operand_) {
      entity_operands_->positions.clear();
      has_entity_operand_ = true;
    }
    entity_operands_->positions.push_back(operand_list_->size() - 1);
  }

  void SetDirectionForward() const {
    if (operands_reversed_ == true) {
      ReverseOperands();
      operands_reversed_ = false;
    }
  }

  void SetDirectionBackward() const {
    if (operands_reversed_ == false) {
      ReverseOperands();
      operands_reversed_ = true;
    }
  }

  // Reverses operand_list_. A list with fewer than two operands does not
  // change, so it returns early and skips the entity operand positions too.
  // The push right after Clear() takes this path, so it does not call
  // std::reverse().
  void ReverseOperands() const {
    auto first = operand_list_->begin();
    auto last = operand_list_->end();
    if (first == last || first == --last) {
      return;
    }
    std::reverse(operand_list_->begin(), operand_list_->end());
    if (UNLIKELY(has_entity_operand_)) {
      ReverseEntityPositions();
    }
  }

  // Updates the entity operand positions after operand_list_ is reversed.
  void ReverseEntityPositions() const {
    const size_t last = operand_list_->size() - 1;
    for (size_t& position : entity_operands_->positions) {
      position = last - position;
    }
  }

  // List of operands, the order of operands depends on operands_reversed_.
  mutable std::unique_ptr<std::vector<Slice>> operand_list_;
  // Copy of operands that are not pinned.
  std::unique_ptr<std::vector<std::unique_ptr<std::string>>> copied_operands_;
  // Records which operands are entity operands. Its content is valid only
  // while has_entity_operand_ is true.
  struct EntityOperands {
    // The index of each entity operand in operand_list_, in its current
    // order. The other operands are plain.
    std::vector<size_t> positions;
    // The type of each operand, built by GetOperandTypes().
    std::vector<ValueType> types;
  };
  // Allocated at the first entity operand and reused after Clear(). When
  // has_entity_operand_ is false, it can hold stale positions.
  mutable std::unique_ptr<EntityOperands> entity_operands_;
  // True if at least one operand is an entity operand (kTypeMergeEntity).
  bool has_entity_operand_ = false;
  // Reversed means the newest update is ordered first.
  mutable bool operands_reversed_ = true;
};

}  // namespace ROCKSDB_NAMESPACE
