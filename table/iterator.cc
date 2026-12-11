//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "rocksdb/iterator.h"

#include "memory/arena.h"
#include "table/internal_iterator.h"
#include "table/iterator_wrapper.h"

namespace ROCKSDB_NAMESPACE {

Status Iterator::GetProperty(std::string prop_name, std::string* prop) {
  if (prop == nullptr) {
    return Status::InvalidArgument("prop is nullptr");
  }
  if (prop_name == "rocksdb.iterator.is-key-pinned") {
    *prop = "0";
    return Status::OK();
  }
  if (prop_name == "rocksdb.iterator.is-value-pinned") {
    *prop = "0";
    return Status::OK();
  }
  return Status::InvalidArgument("Unidentified property.");
}

namespace {
class EmptyIterator : public Iterator {
 public:
  explicit EmptyIterator(const Status& s) : status_(s) {}
  bool Valid() const override { return false; }
  void Seek(const Slice& /*target*/) override {}
  void SeekForPrev(const Slice& /*target*/) override {}
  void SeekToFirst() override {}
  void SeekToLast() override {}
  void Next() override { assert(false); }
  void Prev() override { assert(false); }
  Slice key() const override {
    assert(false);
    return Slice();
  }
  Slice value() const override {
    assert(false);
    return Slice();
  }
  Status status() const override { return status_; }

 private:
  Status status_;
};

template <class TValue = Slice>
class EmptyInternalIterator : public InternalIteratorBase<TValue> {
 public:
  explicit EmptyInternalIterator(const Status& s) : status_(s) {}
  bool Valid() const override { return false; }
  void Seek(const Slice& /*target*/) override {}
  void SeekForPrev(const Slice& /*target*/) override {}
  void SeekToFirst() override {}
  void SeekToLast() override {}
  void Next() override { assert(false); }
  void Prev() override { assert(false); }
  Slice key() const override {
    assert(false);
    return Slice();
  }
  TValue value() const override {
    assert(false);
    return TValue();
  }
  uint64_t write_unix_time() const override {
    assert(false);
    return std::numeric_limits<uint64_t>::max();
  }
  Status status() const override { return status_; }
  // Never Valid(), so no key() or value() slice can depend on it.
  bool IsSafeToDropWhilePinned() const override { return true; }

 private:
  Status status_;
};
}  // namespace

Iterator* NewEmptyIterator() { return new EmptyIterator(Status::OK()); }

Iterator* NewErrorIterator(const Status& status) {
  return new EmptyIterator(status);
}

// The default bodies of SeekWithHeadMarks() and SeekForPrevWithHeadMarks()
// are defined here and not in table/internal_iterator.h. Inline bodies in that
// header change the inlining choices of the compiler in other files that
// include the header, such as the block iterator, and add instructions to
// their hot paths.
template <class TValue>
void InternalIteratorBase<TValue>::SeekWithHeadMarks(
    const Slice& target, SequenceNumber /*read_seq*/, uint64_t /*read_version*/,
    const ReadOnlyMemTable* /*mark_mem*/, const MemTableHeadMark** used_mark,
    const MemTableHeadMark** last_mark) {
  *used_mark = nullptr;
  *last_mark = nullptr;
  Seek(target);
}
template void InternalIteratorBase<IndexValue>::SeekWithHeadMarks(
    const Slice&, SequenceNumber, uint64_t, const ReadOnlyMemTable*,
    const MemTableHeadMark**, const MemTableHeadMark**);
template void InternalIteratorBase<Slice>::SeekWithHeadMarks(
    const Slice&, SequenceNumber, uint64_t, const ReadOnlyMemTable*,
    const MemTableHeadMark**, const MemTableHeadMark**);

template <class TValue>
void InternalIteratorBase<TValue>::SeekForPrevWithHeadMarks(
    const Slice& target, SequenceNumber /*read_seq*/, uint64_t /*read_version*/,
    const ReadOnlyMemTable* /*mark_mem*/, const MemTableHeadMark** used_mark,
    const MemTableHeadMark** last_mark) {
  *used_mark = nullptr;
  *last_mark = nullptr;
  SeekForPrev(target);
}
template void InternalIteratorBase<IndexValue>::SeekForPrevWithHeadMarks(
    const Slice&, SequenceNumber, uint64_t, const ReadOnlyMemTable*,
    const MemTableHeadMark**, const MemTableHeadMark**);
template void InternalIteratorBase<Slice>::SeekForPrevWithHeadMarks(
    const Slice&, SequenceNumber, uint64_t, const ReadOnlyMemTable*,
    const MemTableHeadMark**, const MemTableHeadMark**);

template <class TValue>
InternalIteratorBase<TValue>* NewErrorInternalIterator(const Status& status) {
  return new EmptyInternalIterator<TValue>(status);
}
template InternalIteratorBase<IndexValue>* NewErrorInternalIterator(
    const Status& status);
template InternalIteratorBase<Slice>* NewErrorInternalIterator(
    const Status& status);

template <class TValue>
InternalIteratorBase<TValue>* NewErrorInternalIterator(const Status& status,
                                                       Arena* arena) {
  if (arena == nullptr) {
    return NewErrorInternalIterator<TValue>(status);
  } else {
    auto mem = arena->AllocateAligned(sizeof(EmptyInternalIterator<TValue>));
    return new (mem) EmptyInternalIterator<TValue>(status);
  }
}
template InternalIteratorBase<IndexValue>* NewErrorInternalIterator(
    const Status& status, Arena* arena);
template InternalIteratorBase<Slice>* NewErrorInternalIterator(
    const Status& status, Arena* arena);

template <class TValue>
InternalIteratorBase<TValue>* NewEmptyInternalIterator() {
  return new EmptyInternalIterator<TValue>(Status::OK());
}
template InternalIteratorBase<IndexValue>* NewEmptyInternalIterator();
template InternalIteratorBase<Slice>* NewEmptyInternalIterator();

template <class TValue>
InternalIteratorBase<TValue>* NewEmptyInternalIterator(Arena* arena) {
  if (arena == nullptr) {
    return NewEmptyInternalIterator<TValue>();
  } else {
    auto mem = arena->AllocateAligned(sizeof(EmptyInternalIterator<TValue>));
    return new (mem) EmptyInternalIterator<TValue>(Status::OK());
  }
}
template InternalIteratorBase<IndexValue>* NewEmptyInternalIterator(
    Arena* arena);
template InternalIteratorBase<Slice>* NewEmptyInternalIterator(Arena* arena);

}  // namespace ROCKSDB_NAMESPACE
