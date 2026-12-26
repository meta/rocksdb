//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/blob/blob_file_meta.h"
#include "db/blob/blob_index.h"
#include "db/dbformat.h"
#include "db/version_set.h"
#include "db/wide/wide_column_serialization.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

// Replaces references that an immutable input Version cannot serve with
// deletions or entities containing the surviving columns. Input values must
// already be prepared, as they are for compaction input. Neither input is
// owned.
class MissingBlobRepairIterator : public InternalIterator {
 public:
  // Which references are repaired.
  enum class Mode {
    // References to blob files absent from the input Version
    // (skip_missing_blob_files).
    kMissingFiles,
    // References to blob files that the input Version records as dropped (see
    // VersionStorageInfo::GetDroppedBlobFiles()), and indirect references
    // whose physical file the input Version marks lost
    // (VersionStorageInfo::IsBlobReferenceLost()).
    kDroppedOrLostFiles,
  };

  MissingBlobRepairIterator(InternalIterator* input,
                            const VersionStorageInfo* input_storage,
                            size_t timestamp_size, Mode mode)
      : input_(input),
        input_storage_(input_storage),
        timestamp_size_(timestamp_size),
        mode_(mode) {
    assert(input_);
    assert(input_storage_);
    Update();
  }

  bool Valid() const override { return input_->Valid() && status_.ok(); }

  void SeekToFirst() override {
    input_->SeekToFirst();
    Update();
  }

  void SeekToLast() override {
    input_->SeekToLast();
    Update();
  }

  void Seek(const Slice& target) override {
    // A rewritten type can sort after its original type at the same sequence.
    const std::string target_copy = target.ToString();
    ParsedInternalKey parsed;
    status_ = ParseInternalKey(target_copy, &parsed, false);
    if (!status_.ok()) {
      return;
    }
    InternalKey seek_key(parsed.user_key, parsed.sequence, kValueTypeForSeek);
    input_->Seek(seek_key.Encode());
    Update();
    while (Valid() && input_storage_->InternalComparator()->Compare(
                          key(), target_copy) < 0) {
      Next();
    }
  }

  void SeekForPrev(const Slice& target) override {
    const std::string target_copy = target.ToString();
    input_->SeekForPrev(target_copy);
    Update();
    while (Valid() && input_storage_->InternalComparator()->Compare(
                          key(), target_copy) > 0) {
      Prev();
    }
  }

  void Next() override {
    assert(Valid());
    input_->Next();
    Update();
  }

  void Prev() override {
    assert(Valid());
    input_->Prev();
    Update();
  }

  Slice key() const override {
    assert(Valid());
    return repaired_key_.empty() ? input_->key() : Slice(repaired_key_);
  }

  Slice value() const override {
    assert(Valid());
    return value_rewritten_ ? Slice(repaired_value_) : input_->value();
  }

  uint64_t write_unix_time() const override {
    return input_->write_unix_time();
  }

  Status status() const override { return status_; }

  bool PrepareValue() override {
    assert(Valid());
    return true;
  }

  void SetPinnedItersMgr(PinnedIteratorsManager* manager) override {
    input_->SetPinnedItersMgr(manager);
  }

  bool IsKeyPinned() const override {
    return repaired_key_.empty() && input_->IsKeyPinned();
  }

  bool IsValuePinned() const override {
    return !value_rewritten_ && input_->IsValuePinned();
  }

  bool IsSafeToDropWhilePinned() const override {
    return !value_rewritten_ && input_->IsSafeToDropWhilePinned();
  }

  bool IsDeleteRangeSentinelKey() const override {
    return input_->IsDeleteRangeSentinelKey();
  }

  bool MayBeOutOfLowerBound() override {
    return input_->MayBeOutOfLowerBound();
  }

  IterBoundCheck UpperBoundCheckResult() override {
    return input_->UpperBoundCheckResult();
  }

  void SetRangeDelReadSeqno(SequenceNumber sequence) override {
    input_->SetRangeDelReadSeqno(sequence);
  }

  void GetReadaheadState(ReadaheadFileInfo* state) override {
    input_->GetReadaheadState(state);
  }

  void SetReadaheadState(ReadaheadFileInfo* state) override {
    input_->SetReadaheadState(state);
  }

  Status GetProperty(std::string name, std::string* value) override {
    return input_->GetProperty(std::move(name), value);
  }

  bool IsRepairDeletion() const { return repair_deletion_; }

 private:
  // Only external, non-TTL indexes use the input Version's blob file set.
  // Absence, drop and loss are checked in metadata; inline, same-file and
  // legacy TTL indexes retain their existing resolution rules.
  bool IsMissing(const BlobIndex& index) const {
    if (mode_ == Mode::kDroppedOrLostFiles) {
      return input_storage_->IsDroppedBlobIndex(index) ||
             input_storage_->IsBlobReferenceLost(index);
    }
    if (index.IsInlined() || index.HasTTL() || index.IsSameFile()) {
      return false;
    }
    const VersionStorageInfo::BlobFiles::const_iterator it =
        input_storage_->GetBlobFileMetaDataLB(index.file_number());
    return it == input_storage_->GetBlobFiles().end() ||
           (*it)->GetBlobFileNumber() != index.file_number();
  }

  // Preserve the sequence and user-key timestamp so the lost value continues
  // to hide older versions, including versions retained for snapshots.
  void SetDeletion(const ParsedInternalKey& parsed) {
    repaired_key_ = input_->key().ToString();
    const ValueType type =
        timestamp_size_ == 0 ? kTypeDeletion : kTypeDeletionWithTimestamp;
    UpdateInternalKey(&repaired_key_, parsed.sequence, type);
    value_rewritten_ = true;
    repair_deletion_ = true;
  }

  // Inspect column indexes without resolving blob payloads. Only loss of every
  // column becomes a deletion.
  Status RepairEntity(const ParsedInternalKey& parsed) {
    WideColumnSerialization::BlobColumnRemoval removal;
    Status s = WideColumnSerialization::RemoveBlobColumns(
        input_->value(),
        [this](const BlobIndex& index) { return IsMissing(index); },
        &repaired_value_, removal);
    if (!s.ok()) {
      return s;
    }
    if (removal == WideColumnSerialization::BlobColumnRemoval::kAll) {
      SetDeletion(parsed);
    } else if (removal == WideColumnSerialization::BlobColumnRemoval::kSome) {
      value_rewritten_ = true;
    }
    return Status::OK();
  }

  // Reset rewritten buffers on every movement. Preserve input errors and range
  // deletion sentinels before decoding point values; malformed indexes fail.
  void Update() {
    repaired_key_.clear();
    repaired_value_.clear();
    value_rewritten_ = false;
    repair_deletion_ = false;
    status_ = input_->status();
    if (!status_.ok() || !input_->Valid() ||
        input_->IsDeleteRangeSentinelKey()) {
      return;
    }

    ParsedInternalKey parsed;
    status_ = ParseInternalKey(input_->key(), &parsed, false);
    if (!status_.ok() || (parsed.type != kTypeBlobIndex &&
                          parsed.type != kTypeWideColumnEntity)) {
      return;
    }
    BlobIndex index;
    if (parsed.user_key.size() < timestamp_size_) {
      status_ =
          Status::Corruption("Blob reference key has an invalid timestamp");
    } else if (parsed.type == kTypeWideColumnEntity) {
      status_ = RepairEntity(parsed);
    } else {
      status_ = index.DecodeFrom(input_->value());
    }
    if (!status_.ok()) {
      return;
    }
    if (parsed.type == kTypeBlobIndex && IsMissing(index)) {
      SetDeletion(parsed);
    }
  }

  InternalIterator* input_;
  const VersionStorageInfo* input_storage_;
  size_t timestamp_size_;
  std::string repaired_key_;
  std::string repaired_value_;
  Status status_;
  Mode mode_;
  bool value_rewritten_ = false;
  bool repair_deletion_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
