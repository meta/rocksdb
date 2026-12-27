//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once
#include <cassert>
#include <cstdint>
#include <memory>
#include <string>

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/db_iter.h"
#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/range_del_aggregator.h"
#include "db/read_callback.h"
#include "memory/arena.h"
#include "options/cf_options.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {

class Arena;
class Version;

// A wrapper iterator which wraps DB Iterator and the arena, with which the DB
// iterator is supposed to be allocated. This class is used as an entry point of
// a iterator hierarchy whose memory can be allocated inline. In that way,
// accessing the iterator tree can be more cache friendly. It is also faster
// to allocate.
// When using the class's Iterator interface, the behavior is exactly
// the same as the inner DBIter.
//
// Column family lifetime
//
// ColumnFamilyData is reference counted. The owners of a reference are:
//   - the ColumnFamilySet, from creation until the column family is dropped;
//   - each ColumnFamilyHandle;
//   - each SuperVersion, the installed one and each older one that a reader
//     still pins (SuperVersion::Init() takes the reference and
//     SuperVersion::Cleanup() releases it);
//   - a RefreshColumnFamilyRef, while DoRefresh() runs.
//
// The iterator does not own a reference to its column family. The
// SuperVersion it reads (sv_) holds one, so iteration keeps working after the
// column family is dropped and its handles are destroyed.
//
// After a column family is dropped and its last handle is destroyed, only
// SuperVersions reference it. When a release then drops the count from 2 to 1
// while a SuperVersion is installed, ColumnFamilyData::UnrefAndTryDelete()
// releases the installed SuperVersion and resets the thread-local SuperVersion
// cache. From then on no SuperVersion is installed, and the only SuperVersion
// left is the last one installed, which this iterator holds (directly, or as
// the base of a replaced Version view, see SuperVersion::view_base).
//
// Refresh() and auto-refresh therefore:
//   1. Keep the iterator in place only while the SuperVersion number is
//      unchanged, sv_ is not a replaced Version view, and the snapshot, if any,
//      has no replaced Version. Then sv_ is the newest SuperVersion, so that
//      path reads only sv_ and the column family's atomic SuperVersion number.
//      It needs no column family reference and works whether or not a
//      SuperVersion is installed.
//   2. Rebuild in DoRefresh(), which holds a temporary column family reference
//      (RefreshColumnFamilyRef). A rebuild of a live column family uses the
//      installed SuperVersion and the thread-local cache, which the release
//      from 2 to 1 frees. The temporary reference, sv_'s reference and the
//      reference of the releasing owner make the count at least 3 before any
//      other owner releases, so no such release drops it from 2 to 1 while
//      the rebuild runs.
//   3. Do not use the thread-local SuperVersion cache in a rebuild once they
//      see that the column family is dropped: the release from 2 to 1 may
//      have happened before the temporary reference was taken, so the cache
//      may be gone. They take the installed SuperVersion under the DB mutex,
//      or, if none is installed, sv_ or the base of sv_ when sv_ is a view.
//   4. Reference the new SuperVersion before they release the old one. With
//      no installed SuperVersion, the new SuperVersion is sv_ itself, or the
//      base of sv_ when sv_ is a view, and releasing the old iterator first
//      could free it.
class ArenaWrappedDBIter : public Iterator {
 public:
  ArenaWrappedDBIter() = default;
  // No copying allowed
  ArenaWrappedDBIter(const ArenaWrappedDBIter&) = delete;
  ArenaWrappedDBIter& operator=(const ArenaWrappedDBIter&) = delete;
  ArenaWrappedDBIter(ArenaWrappedDBIter&&) = delete;
  ArenaWrappedDBIter& operator=(ArenaWrappedDBIter&&) = delete;

  ~ArenaWrappedDBIter() override {
    if (db_iter_ != nullptr) {
      DestroyDBIter();
    } else {
      assert(false);
    }
  }

  // Get the arena to be used to allocate memory for DBIter to be wrapped,
  // as well as child iterators in it.
  virtual Arena* GetArena() { return &arena_; }

  const ReadOptions& GetReadOptions() { return read_options_; }

  // Set the internal iterator wrapped inside the DB Iterator. Usually it is
  // a merging iterator.
  virtual void SetIterUnderDBIter(InternalIterator* iter) {
    SetIterUnderDBIterImpl(iter);
  }

  void SetMemtableRangetombstoneIter(
      std::unique_ptr<TruncatedRangeDelIterator>* iter) {
    memtable_range_tombstone_iter_ = iter;
  }

  bool Valid() const override { return db_iter_->Valid(); }
  void SeekToFirst() override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    db_iter_->SeekToFirst();
  }
  void SeekToLast() override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    db_iter_->SeekToLast();
  }
  // 'target' does not contain timestamp, even if user timestamp feature is
  // enabled.
  void Seek(const Slice& target) override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    MaybeAutoRefresh(true /* is_seek */, DBIter::kForward);
    db_iter_->Seek(target);
  }

  void SeekForPrev(const Slice& target) override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    MaybeAutoRefresh(true /* is_seek */, DBIter::kReverse);
    db_iter_->SeekForPrev(target);
  }

  void Next() override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    db_iter_->Next();
    MaybeAutoRefresh(false /* is_seek */, DBIter::kForward);
  }

  void Prev() override {
    if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
      return;
    }
    db_iter_->Prev();
    MaybeAutoRefresh(false /* is_seek */, DBIter::kReverse);
  }

  Slice key() const override { return db_iter_->key(); }
  Slice value() const override { return db_iter_->value(); }
  const WideColumns& columns() const override { return db_iter_->columns(); }
  Status status() const override { return db_iter_->status(); }
  Slice timestamp() const override { return db_iter_->timestamp(); }
  bool IsBlob() const { return db_iter_->IsBlob(); }

  Status GetProperty(std::string prop_name, std::string* prop) override;

  Status Refresh() override;
  Status Refresh(const Snapshot*) override;

  bool PrepareValue() override {
    return EnsureInternalIteratorInitialized(nullptr).ok() &&
           db_iter_->PrepareValue();
  }

  void Prepare(const MultiScanArgs& scan_opts) override;

  // FIXME: we could just pass SV in for mutable cf option, version and version
  // number, but this is used by SstFileReader which does not have a SV.
  void Init(Env* env, const ReadOptions& read_options,
            const ImmutableOptions& ioptions,
            const MutableCFOptions& mutable_cf_options, const Version* version,
            const SequenceNumber& sequence, uint64_t version_number,
            ReadCallback* read_callback, ColumnFamilyHandleImpl* cfh,
            bool expose_blob_index, bool allow_refresh,
            ReadOnlyMemTable* active_mem, DBImpl* db_impl = nullptr,
            ColumnFamilyData* cfd = nullptr);

  // Store parameters used only by explicit/auto-refresh.
  void StoreRefreshInfo(ReadCallback* read_callback, bool expose_blob_index) {
    read_callback_ = read_callback;
    expose_blob_index_ = expose_blob_index;
  }

  void StoreDeferredInitInfo(DBImpl* db_impl, ColumnFamilyData* cfd,
                             SuperVersion* sv, const SequenceNumber& sequence,
                             bool allow_mark_memtable_for_flush) {
    assert(cfd != nullptr);
    assert(sv != nullptr);
    db_impl_ = db_impl;
    cfd_ = cfd;
    sv_ = sv;
    sequence_ = sequence;
    allow_mark_memtable_for_flush_ = allow_mark_memtable_for_flush;
  }

 private:
  Status EnsureInternalIteratorInitialized(const MultiScanArgs* scan_opts);
  void SetIterUnderDBIterImpl(InternalIterator* iter) {
    db_iter_->SetIter(iter);
    internal_iter_initialized_ = true;
  }
  // Releases sv_ if this object owns its reference, which it does only before
  // the internal iterator is initialized (lazy initialization). After that,
  // the internal iterator owns it.
  void ReleaseSuperVersionIfOwned();
  void DestroyDBIter();
  void DestroyDBIterAndArena();

  // Returns a new reference to the SuperVersion that a rebuild reads: the
  // installed SuperVersion, or, for a dropped column family that has none
  // left, sv_ or the base of sv_ when sv_ is a replaced Version view. It
  // never returns a view. For a live column family, it goes through the
  // thread-local SuperVersion cache. For a dropped one, which may have lost
  // that cache, it takes the DB mutex.
  // REQUIRES: the caller holds a RefreshColumnFamilyRef.
  SuperVersion* GetReferencedSuperVersionForRefresh();

  // Rebuilds the iterator on the SuperVersion from
  // GetReferencedSuperVersionForRefresh(), holding a RefreshColumnFamilyRef
  // while it runs. A read with ReadOptions::timestamp must not read history
  // that the new SuperVersion has already collapsed, so DoRefresh() first runs
  // the same timestamp check as DBImpl::NewIterator(). If the check fails,
  // DoRefresh() sets *read_ts_too_old (if read_ts_too_old is not nullptr),
  // returns InvalidArgument and leaves the iterator unchanged. Otherwise it
  // returns the status of the new internal iterator. An error then comes from
  // the rebuild, after the old iterator is destroyed, and status() reports it.
  Status DoRefresh(const Snapshot* snapshot, uint64_t sv_number,
                   bool* read_ts_too_old);

  // If DoRefresh() rejects the new SuperVersion for the read timestamp, the
  // iterator keeps reading its old SuperVersion and stops refreshing
  // automatically. If the rebuild fails, the iterator reports the error
  // through status(). See the comment at the DoRefresh() call in the
  // implementation.
  void MaybeAutoRefresh(bool is_seek, DBIter::Direction direction);

  DBIter* db_iter_ = nullptr;
  Arena arena_;
  // Always sv_->version_number while sv_ is set (DoRefresh() updates both).
  // The in-place path of Refresh() relies on it.
  uint64_t sv_number_ = 0;
  DBImpl* db_impl_ = nullptr;
  // Not owned. sv_ holds a reference to it, so it stays allocated after its
  // handles are destroyed and it is dropped.
  ColumnFamilyData* cfd_ = nullptr;
  // The SuperVersion this iterator reads. This object owns its reference until
  // the internal iterator is initialized, and the internal iterator owns it
  // after that, so it stays valid while the internal iterator lives. Refresh()
  // reads it: the in-place path uses its memtable, and a rebuild of a dropped
  // column family can reuse it.
  SuperVersion* sv_ = nullptr;
  SequenceNumber sequence_ = kMaxSequenceNumber;
  bool internal_iter_initialized_ = false;
  bool prepare_called_ = false;
  ReadOptions read_options_;
  ReadOptions child_read_options_;
  ReadCallback* read_callback_ = nullptr;
  bool expose_blob_index_ = false;
  bool allow_refresh_ = true;
  bool allow_mark_memtable_for_flush_ = true;
  // If this is nullptr, it means the mutable memtable does not contain range
  // tombstone when added under this DBIter.
  std::unique_ptr<TruncatedRangeDelIterator>* memtable_range_tombstone_iter_ =
      nullptr;
};

ArenaWrappedDBIter* NewArenaWrappedDbIterator(
    Env* env, const ReadOptions& read_options, ColumnFamilyHandleImpl* cfh,
    SuperVersion* sv, const SequenceNumber& sequence,
    ReadCallback* read_callback, DBImpl* db_impl, bool expose_blob_index,
    bool allow_refresh, bool allow_mark_memtable_for_flush);
}  // namespace ROCKSDB_NAMESPACE
