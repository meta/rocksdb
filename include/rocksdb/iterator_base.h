//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include "rocksdb/cleanable.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class IteratorBase : public Cleanable {
 public:
  IteratorBase() {}
  // No copying allowed
  IteratorBase(const IteratorBase&) = delete;
  void operator=(const IteratorBase&) = delete;
  IteratorBase(IteratorBase&&) = delete;
  void operator=(IteratorBase&&) = delete;

  virtual ~IteratorBase() {}

  // An iterator is either positioned at a key/value pair, or
  // not valid.  This method returns true iff the iterator is valid.
  // Always returns false if !status().ok().
  virtual bool Valid() const = 0;

  // Position at the first key in the source.  The iterator is Valid()
  // after this call iff the source is not empty.
  virtual void SeekToFirst() = 0;

  // Position at the last key in the source.  The iterator is
  // Valid() after this call iff the source is not empty.
  virtual void SeekToLast() = 0;

  // Position at the first key in the source that at or past target.
  // The iterator is Valid() after this call iff the source contains
  // an entry that comes at or past target.
  // All Seek*() methods clear any error status() that the iterator had prior to
  // the call; after the seek, status() indicates only the error (if any) that
  // happened during the seek, not any past errors.
  // Target does not contain timestamp.
  virtual void Seek(const Slice& target) = 0;

  // Position at the last key in the source that at or before target.
  // The iterator is Valid() after this call iff the source contains
  // an entry that comes at or before target.
  // Target does not contain timestamp.
  virtual void SeekForPrev(const Slice& target) = 0;

  // Moves to the next entry in the source.  After this call, Valid() is
  // true iff the iterator was not positioned at the last entry in the source.
  // REQUIRES: Valid()
  virtual void Next() = 0;

  // Moves to the previous entry in the source.  After this call, Valid() is
  // true iff the iterator was not positioned at the first entry in source.
  // REQUIRES: Valid()
  virtual void Prev() = 0;

  // If supported, the DB state that the iterator reads from is updated to
  // the latest state. The iterator will be invalidated after the call.
  // Regardless of whether the iterator was created/refreshed previously
  // with or without a snapshot, the iterator will be reading the
  // latest DB state after this call.
  // Note that you will need to call a Seek*() function to get the iterator
  // back into a valid state before calling a function that assumes the
  // state is already valid, like Next().
  // Refresh can release the memory backing keys and values that the iterator
  // reported as pinned (see the "rocksdb.iterator.is-key-pinned" and
  // "rocksdb.iterator.is-value-pinned" properties and ReadOptions::pin_data).
  // With ReadOptions::auto_refresh_iterator_with_snapshot, Seek(),
  // SeekForPrev(), Next() and Prev() can refresh the iterator too.
  // With ReadOptions::timestamp, Refresh() returns InvalidArgument under the
  // same condition as DB::NewIterator(): the read timestamp is below
  // full_history_ts_low as of the column family's latest memtable switch or
  // change to its files or options. A raise by IncreaseFullHistoryTsLow() takes
  // effect at the next such switch or change. The iterator then keeps its
  // position and keeps reading the same DB state as before the call, so it
  // also keeps holding the memtables and SST files of that state.
  // full_history_ts_low never decreases, so every later Refresh() at the same
  // read timestamp fails in the same way. Only destroying the iterator releases
  // those resources.
  virtual Status Refresh() { return Refresh(nullptr); }

  // Similar to Refresh() but the iterator will be reading the latest DB state
  // under the given snapshot. Pinned keys and values are affected as with
  // Refresh().
  virtual Status Refresh(const class Snapshot*) {
    return Status::NotSupported("Refresh() is not supported");
  }

  // When ReadOptions::allow_unprepared_value is set, the iterator may defer
  // loading and/or preparing the value when moving to a different entry (i.e.
  // during SeekToFirst/SeekToLast/Seek/SeekForPrev/Next/Prev operations). This
  // can be used to save on I/O and/or CPU when the values associated with
  // certain keys may not be used by the application. When
  // allow_unprepared_value is true, the application is expected to call this
  // method before accessing the value to ensure it is prepared (for all entries
  // whose values are actually needed). Note: it is safe to call this method for
  // entries whose values are already prepared.
  //
  // Returns true on success. Returns false and sets Valid() to false and
  // status() to non-OK if there is an error while loading or preparing the
  // value.
  //
  // Note: this option currently only applies to 1) large values stored in blob
  // files using BlobDB and 2) multi-column-family iterators (CoalescingIterator
  // and AttributeGroupIterator). Otherwise, it has no effect.
  //
  // REQUIRES: Valid()
  virtual bool PrepareValue() { return true; }

  // Return the key for the current entry.  The underlying storage for
  // the returned slice is valid only until the next modification of the
  // iterator (i.e. the next SeekToFirst/SeekToLast/Seek/SeekForPrev/Next/Prev
  // operation).
  // REQUIRES: Valid()
  virtual Slice key() const = 0;

  // If an error has occurred, return it.  Else return an ok status.
  // If non-blocking IO is requested and this operation cannot be
  // satisfied without doing some IO, then this returns Status::Incomplete().
  virtual Status status() const = 0;
};

}  // namespace ROCKSDB_NAMESPACE
