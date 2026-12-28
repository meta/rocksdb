//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/arena_wrapped_db_iter.h"

#include <new>
#include <utility>

#include "db/range_tombstone_fragmenter.h"
#include "file/file_util.h"
#include "logging/logging.h"
#include "memory/arena.h"
#include "monitoring/instrumented_mutex.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/iterator.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/options.h"
#include "table/internal_iterator.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Holds a column family reference while DoRefresh() rebuilds the iterator.
//
// Why: a rebuild of a live column family takes the installed SuperVersion
// through the thread-local SuperVersion cache. If another thread drops the
// column family and destroys its last handle, that release can drop the
// reference count from 2 to 1. ColumnFamilyData::UnrefAndTryDelete() then
// releases the installed SuperVersion and resets the thread-local cache,
// possibly while the rebuild uses them.
//
// How: with this reference and the one held by the iterator's SuperVersion,
// the count is at least 3 before any other owner releases its reference, so
// that release never drops it from 2 to 1. Only the release of this reference
// can, after the rebuild, and it then takes the DB mutex. The owners of a
// column family reference are listed under "Column family lifetime" in
// arena_wrapped_db_iter.h.
class RefreshColumnFamilyRef {
 public:
  RefreshColumnFamilyRef(ColumnFamilyData* cfd, DBImpl* db_impl)
      : cfd_(cfd), db_impl_(db_impl) {
    cfd_->Ref();
  }
  ~RefreshColumnFamilyRef() {
    if (cfd_->UnrefIfNotLastTwo()) {
      return;
    }
    // Only for a dropped column family with no handles left. This can release
    // the column family's installed SuperVersion, but cannot free the column
    // family: the iterator's SuperVersion still references it.
    InstrumentedMutexLock lock(db_impl_->mutex());
    [[maybe_unused]] const bool deleted = cfd_->UnrefAndTryDelete();
    assert(!deleted);
  }
  RefreshColumnFamilyRef(const RefreshColumnFamilyRef&) = delete;
  RefreshColumnFamilyRef& operator=(const RefreshColumnFamilyRef&) = delete;
  RefreshColumnFamilyRef(RefreshColumnFamilyRef&&) = delete;
  RefreshColumnFamilyRef& operator=(RefreshColumnFamilyRef&&) = delete;

 private:
  ColumnFamilyData* const cfd_;
  DBImpl* const db_impl_;
};
}  // namespace

inline static SequenceNumber GetSeqNum(const DBImpl* db, const Snapshot* s) {
  if (s) {
    return s->GetSequenceNumber();
  } else {
    return db->GetLatestSequenceNumber();
  }
}

Status ArenaWrappedDBIter::GetProperty(std::string prop_name,
                                       std::string* prop) {
  if (prop_name == "rocksdb.iterator.super-version-number") {
    if (!internal_iter_initialized_) {
      *prop = std::to_string(sv_number_);
      return Status::OK();
    }
    // First try to pass the value returned from inner iterator.
    if (!db_iter_->GetProperty(prop_name, prop).ok()) {
      *prop = std::to_string(sv_number_);
    }
    return Status::OK();
  }
  if (!EnsureInternalIteratorInitialized(nullptr).ok()) {
    return db_iter_->status();
  }
  return db_iter_->GetProperty(std::move(prop_name), prop);
}

void ArenaWrappedDBIter::ReleaseSuperVersionIfOwned() {
  if (!internal_iter_initialized_ && sv_ != nullptr) {
    assert(db_impl_ != nullptr);
    db_impl_->CleanupIteratorSuperVersion(
        sv_, read_options_.background_purge_on_iterator_cleanup);
    sv_ = nullptr;
  }
}

void ArenaWrappedDBIter::DestroyDBIter() {
  db_iter_->~DBIter();
  ReleaseSuperVersionIfOwned();
}

void ArenaWrappedDBIter::DestroyDBIterAndArena() {
  DestroyDBIter();
  arena_.~Arena();
}

Status ArenaWrappedDBIter::EnsureInternalIteratorInitialized(
    const MultiScanArgs* scan_opts) {
  if (internal_iter_initialized_) {
    return Status::OK();
  }
  if (db_impl_ == nullptr || cfd_ == nullptr || sv_ == nullptr) {
    Status s = Status::InvalidArgument(
        "Internal iterator cannot be initialized without deferred DB state");
    db_iter_->set_status(s);
    db_iter_->set_valid(false);
    return s;
  }

  const MultiScanArgs* pruning_scan_opts =
      scan_opts != nullptr && scan_opts->HasBoundedScanRanges() ? scan_opts
                                                                : nullptr;
  child_read_options_ = read_options_;
  child_read_options_.snapshot = nullptr;
  InternalIterator* internal_iter = db_impl_->NewInternalIterator(
      child_read_options_, cfd_, sv_, &arena_, sequence_,
      /*allow_unprepared_value=*/true, this, pruning_scan_opts);
  SetIterUnderDBIterImpl(internal_iter);
  return Status::OK();
}

void ArenaWrappedDBIter::Init(
    Env* env, const ReadOptions& read_options, const ImmutableOptions& ioptions,
    const MutableCFOptions& mutable_cf_options, const Version* version,
    const SequenceNumber& sequence, uint64_t version_number,
    ReadCallback* read_callback, ColumnFamilyHandleImpl* cfh,
    bool expose_blob_index, bool allow_refresh, ReadOnlyMemTable* active_mem,
    DBImpl* db_impl, ColumnFamilyData* cfd) {
  read_options_ = read_options;
  child_read_options_ = read_options;
  if (!CheckFSFeatureSupport(env->GetFileSystem().get(),
                             FSSupportedOps::kAsyncIO)) {
    read_options_.async_io = false;
  }
  read_options_.total_order_seek |= ioptions.prefix_seek_opt_in_only;

  if (cfh != nullptr) {
    db_impl = cfh->db();
    cfd = cfh->cfd();
  }

  db_iter_ = DBIter::NewIter(env, read_options_, ioptions, mutable_cf_options,
                             ioptions.user_comparator,
                             /*internal_iter=*/nullptr, version, sequence,
                             read_callback, active_mem, /*cfh=*/nullptr,
                             expose_blob_index, &arena_, db_impl, cfd);

  sv_number_ = version_number;
  allow_refresh_ = allow_refresh;
  allow_mark_memtable_for_flush_ = active_mem;
  memtable_range_tombstone_iter_ = nullptr;
}

void ArenaWrappedDBIter::MaybeAutoRefresh(bool is_seek,
                                          DBIter::Direction direction) {
  if (cfd_ != nullptr && read_options_.snapshot != nullptr && allow_refresh_ &&
      read_options_.auto_refresh_iterator_with_snapshot) {
    // The intent here is to capture the superversion number change
    // reasonably soon from the time it actually happened. As such,
    // we're fine with weaker synchronization / ordering guarantees
    // provided by relaxed atomic (in favor of less CPU / mem overhead).
    uint64_t cur_sv_number = cfd_->GetSuperVersionNumberRelaxed();
    if ((sv_number_ != cur_sv_number) && status().ok()) {
      // Changing iterators' direction is pretty heavy-weight operation and
      // could have unintended consequences when it comes to prefix seek.
      // Therefore, we need an efficient implementation that does not duplicate
      // the effort by doing things like double seek(forprev).
      //
      // Auto refresh can be triggered on the following groups of operations:
      //
      //  1. [Seek]: Seek(), SeekForPrev()
      //  2. [Non-Seek]: Next(), Prev()
      //
      // In case of 'Seek' group, procedure is fairly straightforward as we'll
      // simply call refresh and then invoke the operation on intended target.
      //
      // In case of 'Non-Seek' group, we'll first advance the cursor by invoking
      // intended user operation (Next() or Prev()), capture the target key T,
      // refresh the iterator and then reconcile the refreshed iterator by
      // explicitly calling [Seek(T) or SeekForPrev(T)]. Below is an example
      // flow for Next(), but same principle applies to Prev():
      //
      //
      //          T0: Before the operation     T1: Execute Next()
      //                         |                      |
      //                         |         -------------
      //                         |        |   * capture the key (T)
      //           DBIter(SV#A)  |        |
      //          --------------\ /------\ /---------
      //  SV #A  |     ... ->  [ X ] -> [ T ] -> ... |
      //          -----------------------------------
      //                                / |
      //                               /  |
      //                              /  T2: Refresh iterator
      //                             /
      //           DBIter(SV#A')    /
      //          ----------------------------------
      //  SV #A' |       ... ->  [ T ] -> ...       |
      //          ----------------/ \---------------
      //                           |
      //                            ---- T3: Seek(T)
      //
      bool valid = false;
      std::string key;
      if (!is_seek && db_iter_->Valid()) {
        // The key() Slice is valid until the iterator state changes.
        // Given that refresh is heavy-weight operation it itself,
        // we should copy the target key upfront to avoid reading bad value.
        valid = true;
        key = db_iter_->key().ToString();
      }

      // It's perfectly fine to unref the corresponding superversion
      // as we rely on pinning behavior of snapshot for consistency.
      bool read_ts_too_old = false;
      const Status s =
          DoRefresh(read_options_.snapshot, cur_sv_number, &read_ts_too_old);
      if (!s.ok()) {
        if (read_ts_too_old) {
          // DoRefresh() rejected the new SuperVersion for the read timestamp
          // and left the iterator unchanged. Its old SuperVersion is still
          // correct for the snapshot and the read timestamp.
          // full_history_ts_low never decreases, so every later refresh at the
          // same read timestamp would be rejected too. Stop refreshing
          // automatically for the rest of the life of this iterator and keep
          // the old view. The iterator keeps its old SuperVersion and the
          // memory and files that it holds, so log the reason. This runs at
          // most once per iterator, because the flag is cleared here.
          read_options_.auto_refresh_iterator_with_snapshot = false;
          ROCKS_LOG_INFO(cfd_->ioptions().logger,
                         "[%s] Stopped automatic iterator refresh: %s",
                         cfd_->GetName().c_str(), s.ToString().c_str());
        }
        // Otherwise the rebuild failed after the old iterator was destroyed.
        // The replacement reports the error through status(), and a later
        // explicit Refresh() rebuilds it.
        return;
      }

      if (!is_seek && valid) {  // Reconcile new iterator after Next() / Prev()
        if (direction == DBIter::kForward) {
          db_iter_->Seek(key);
        } else {
          assert(direction == DBIter::kReverse);
          db_iter_->SeekForPrev(key);
        }
      }
    }
  }
}

Status ArenaWrappedDBIter::Refresh() { return Refresh(nullptr); }

SuperVersion* ArenaWrappedDBIter::GetReferencedSuperVersionForRefresh() {
  // Why a relaxed read of the dropped flag is safe:
  //   1. A column family loses its thread-local SuperVersion cache only after
  //      it is dropped, when its reference count drops from 2 to 1 under the
  //      DB mutex.
  //   2. While the caller's RefreshColumnFamilyRef is held, no other owner's
  //      release drops the count from 2 to 1, so if that happened, it
  //      happened before the reference was taken.
  //   3. The reference's Ref() is a seq_cst read-modify-write, so it reads the
  //      count after that decrement, which orders the drop before this read.
  // So a stale false is read only for a column family that still has its
  // thread-local cache.
  if (LIKELY(!cfd_->IsDropped())) {
    return cfd_->GetReferencedSuperVersion(db_impl_);
  }
  // A dropped column family keeps its installed SuperVersion until its
  // reference count drops from 2 to 1, which happens only after its last
  // handle is destroyed. Until then (for example, while this iterator pins an
  // older SuperVersion), a newer SuperVersion can still be installed. After
  // that, no SuperVersion is installed again. This iterator then refreshes to
  // the SuperVersion it holds: sv_, or, when sv_ is a replaced Version view,
  // the SuperVersion the view was built from. So this never returns a view.
  InstrumentedMutexLock lock(db_impl_->mutex());
  SuperVersion* installed = cfd_->GetSuperVersion();
  if (installed != nullptr) {
    return installed->Ref();
  }
  return (sv_->view_base != nullptr ? sv_->view_base : sv_)->Ref();
}

Status ArenaWrappedDBIter::DoRefresh(const Snapshot* snapshot,
                                     [[maybe_unused]] uint64_t sv_number,
                                     bool* read_ts_too_old) {
  if (read_ts_too_old != nullptr) {
    *read_ts_too_old = false;
  }
  assert(internal_iter_initialized_);
  assert(cfd_ != nullptr);
  assert(db_impl_ != nullptr);
  RefreshColumnFamilyRef cfd_ref(cfd_, db_impl_);
  Env* env = db_iter_->env();

  // Reference the new SuperVersion before releasing the current one.
  SuperVersion* sv = GetReferencedSuperVersionForRefresh();
  assert(sv->version_number >= sv_number);
  TEST_SYNC_POINT("ArenaWrappedDBIter::DoRefresh:AfterRefSV");
  assert(!sv->is_replaced_version_view);
  // Read the sequence number after referencing the SuperVersion (see
  // DBImpl::SuperVersionMissesIngestion()). Without a snapshot, it is read
  // here. With a snapshot, it is read after the timestamp check below, which
  // must run before the snapshot is read.
  SequenceNumber read_seq = 0;
  if (snapshot == nullptr) {
    read_seq = GetSeqNum(db_impl_, snapshot);
    // See DBImpl::SuperVersionMissesIngestion(). The sequence number is read
    // again after the new reference, so that it is read after the reference,
    // like the first one. The in-place path of Refresh() needs no such loop.
    // An iterator can convert a run over a delete in an ingested file only
    // after the ingestion installs its SuperVersion: a conversion takes the
    // column family's ingestion lock (ColumnFamilyData::ingest_sst_lock_), and
    // the ingestion holds that lock until after the install. So when the
    // in-place path reloads the memtable range tombstones and gets such a
    // conversion, its next check of the SuperVersion number sees the new number
    // and rebuilds through this function.
    while (DBImpl::SuperVersionMissesIngestion(*cfd_, *sv)) {
      sv = db_impl_->ReplaceSuperVersionMissingIngestion(cfd_, sv);
      read_seq = GetSeqNum(db_impl_, snapshot);
    }
  }
  // A read with ReadOptions::timestamp must not read history that sv has
  // already collapsed. This is the same check as in DBImpl::NewIterator(), and
  // it runs before the snapshot is read, in the same order. After a rejected
  // Refresh(snapshot), the caller may release that snapshot. Every later
  // refresh at the same read timestamp is rejected here too, because
  // full_history_ts_low never decreases, so it never reads the released
  // snapshot.
  if (read_options_.timestamp && read_options_.timestamp->size() > 0) {
    const Status s = db_impl_->FailIfReadCollapsedHistory(
        cfd_, sv, *(read_options_.timestamp));
    if (!s.ok()) {
      db_impl_->CleanupSuperVersion(sv);
      if (read_ts_too_old != nullptr) {
        *read_ts_too_old = true;
      }
      return s;
    }
  }
  if (snapshot != nullptr) {
    read_seq = GetSeqNum(db_impl_, snapshot);
    // A snapshot older than a whole-CF replacement reads the replaced Version
    // (see ColumnFamilyData::AddReplacedVersion()). sv is an independent
    // reference, and so is the view.
    SuperVersion* view =
        UNLIKELY(cfd_->MayReadReplacedVersion(read_seq))
            ? db_impl_->GetReplacedVersionView(cfd_, read_seq, sv)
            : nullptr;
    if (view != nullptr) {
      db_impl_->CleanupSuperVersion(sv);
      sv = view;
    }
  }
  // Nothing above changes the iterator. From DestroyDBIterAndArena() on, an
  // error leaves the iterator in error. So a check that can reject sv must go
  // above this point, where returning (after releasing sv) leaves the
  // iterator, its read callback and its memtable range tombstones unchanged.

  // NOTE:
  //
  // Errors like file deletion (as a part of SV cleanup in ~DBIter) will be
  // present in the error log, but won't be reflected in the iterator status.
  // This is by design as we expect compaction to clean up those obsolete files
  // eventually.
  DestroyDBIterAndArena();
  new (&arena_) Arena();
  sv_ = sv;

  if (read_callback_) {
    read_callback_->Refresh(read_seq);
  }
  // The new DBIter does not keep the scan options of an earlier Prepare().
  // Init() sets allow_mark_memtable_for_flush_ from the active memtable, which
  // a replaced Version view does not have. Keep the setting for later
  // refreshes.
  const bool allow_mark_memtable_for_flush = allow_mark_memtable_for_flush_;
  Init(env, read_options_, cfd_->ioptions(), sv->mutable_cf_options,
       sv->current, read_seq, sv->version_number, read_callback_, nullptr,
       expose_blob_index_, allow_refresh_,
       allow_mark_memtable_for_flush ? sv->mem : nullptr, db_impl_, cfd_);
  allow_mark_memtable_for_flush_ = allow_mark_memtable_for_flush;

  InternalIterator* internal_iter = db_impl_->NewInternalIterator(
      read_options_, cfd_, sv, &arena_, read_seq,
      /* allow_unprepared_value */ true, /* db_iter */ this);
  SetIterUnderDBIter(internal_iter);
  internal_iter_initialized_ = true;
  return internal_iter->status();
}

Status ArenaWrappedDBIter::Refresh(const Snapshot* snapshot) {
  if (cfd_ == nullptr || db_impl_ == nullptr || !allow_refresh_) {
    return Status::NotSupported("Creating renew iterator is not allowed.");
  }
  // A tail reader snapshot is a set of pinned SuperVersions, not a sequence
  // number that a current SuperVersion can be read at.
  if (snapshot != nullptr && db_impl_->tail_reader_mode()) {
    return Status::NotSupported(
        "Refresh with a snapshot is not supported on a tail reader");
  }
  assert(db_iter_ != nullptr);

  // TODO(yiwu): For last_seq_same_as_publish_seq_==false, this is not the
  // correct behavior. Will be corrected automatically when we take a snapshot
  // here for the case of WritePreparedTxnDB.
  uint64_t cur_sv_number = cfd_->GetSuperVersionNumber();
  // If we recreate a new internal iterator below (NewInternalIterator()),
  // we will pass in read_options_. We need to make sure it
  // has the right snapshot.
  read_options_.snapshot = snapshot;
  TEST_SYNC_POINT("ArenaWrappedDBIter::Refresh:1");
  TEST_SYNC_POINT("ArenaWrappedDBIter::Refresh:2");

  if (!internal_iter_initialized_) {
    Status s = EnsureInternalIteratorInitialized(nullptr);
    if (!s.ok()) {
      return s;
    }
  }

  // Keeping the current internal iterator and only advancing its sequence
  // number relies on the memtable iterator seeing later inserts.
  const bool memtable_iter_sees_new_writes =
      cfd_->ioptions().memtable_factory->IsTailingIteratorSupported();
  while (true) {
    // An internal iterator in error is rebuilt, also when the SuperVersion did
    // not change. The in-place path below keeps the internal iterator, so it
    // would keep the error, for example the error of a failed rebuild. An
    // error that DBIter sets itself, such as a seek that does not match a
    // prepared scan, takes the in-place path, which keeps the prepared scan.
    // A replaced Version view is not the current state, and a snapshot
    // older than a replacement needs one, so both cases rebuild. A view
    // copies the version number of the SuperVersion it was built from, so the
    // number check alone does not catch these cases.
    if (sv_number_ != cur_sv_number || !memtable_iter_sees_new_writes ||
        !db_iter_->InternalIteratorStatus().ok() ||
        (sv_ != nullptr && sv_->is_replaced_version_view) ||
        (snapshot != nullptr &&
         cfd_->MayReadReplacedVersion(snapshot->GetSequenceNumber()))) {
      return DoRefresh(snapshot, cur_sv_number, /*read_ts_too_old=*/nullptr);
    } else {
      // Refresh in place. This reads only sv_, which this iterator pins, and
      // the column family's atomic SuperVersion number. It does not use the
      // installed SuperVersion or the thread-local SuperVersion cache, so it
      // needs no RefreshColumnFamilyRef (see the class comment).
      //
      // Why sv_->mem holds every write that read_seq covers, unless the
      // re-check below rebuilds:
      //   1. sv_number_ is always sv_->version_number, and here it equals
      //      cur_sv_number. So sv_ had the newest published SuperVersion
      //      number when cur_sv_number was read (for a dropped column family
      //      with no installed SuperVersion, sv_ is the last one installed).
      //   2. sv_->mem is the memtable under this iterator.
      //   3. A memtable switch installs a SuperVersion with a new number
      //      before any write goes to the new memtable.
      //   4. So if read_seq covers a write that sv_->mem lacks, the re-check
      //      of the number below sees a new number and rebuilds the iterator.
      SequenceNumber read_seq = GetSeqNum(db_impl_, snapshot);
      // The new memtable range tombstone iterator reads at read_seq, so it is
      // moved into *memtable_range_tombstone_iter_ only after the SuperVersion
      // number check below passes. If that check fails, the loop calls
      // DoRefresh(), which can reject the new SuperVersion and keep the old
      // DBIter at its old sequence number. That DBIter must keep its old
      // tombstones.
      std::unique_ptr<TruncatedRangeDelIterator> new_range_tombstone_iter;
      // Refresh range-tombstones in MemTable
      if (!read_options_.ignore_range_deletions) {
        TEST_SYNC_POINT_CALLBACK("ArenaWrappedDBIter::Refresh:SV", nullptr);
        auto t = sv_->mem->NewRangeTombstoneIterator(
            read_options_, read_seq, false /* immutable_memtable */);
        if (!t || t->empty()) {
          // memtable_range_tombstone_iter_ reads the range tombstones of
          // sv_->mem, and a memtable never loses range tombstones, so it holds
          // none.
          if (memtable_range_tombstone_iter_) {
            assert(!*memtable_range_tombstone_iter_);
          }
          delete t;
        } else {  // current mutable memtable has range tombstones
          if (!memtable_range_tombstone_iter_) {
            delete t;
            // The memtable under DBIter did not have range tombstone before
            // refresh.
            return DoRefresh(snapshot, cur_sv_number,
                             /*read_ts_too_old=*/nullptr);
          } else {
            new_range_tombstone_iter =
                std::make_unique<TruncatedRangeDelIterator>(
                    std::unique_ptr<FragmentedRangeTombstoneIterator>(t),
                    &cfd_->internal_comparator(), nullptr, nullptr);
          }
        }
      }
      // Check again if the latest super version number is changed
      uint64_t latest_sv_number = cfd_->GetSuperVersionNumber();
      if (latest_sv_number != cur_sv_number) {
        // If the super version number is changed after refreshing,
        // fallback to Re-Init the InternalIterator
        cur_sv_number = latest_sv_number;
        continue;
      }
      if (new_range_tombstone_iter) {
        *memtable_range_tombstone_iter_ = std::move(new_range_tombstone_iter);
      }
      db_iter_->set_sequence(read_seq);
      db_iter_->set_valid(false);
      return Status::OK();
    }
  }
}

void ArenaWrappedDBIter::Prepare(const MultiScanArgs& scan_opts) {
  if (prepare_called_) {
    db_iter_->set_status(Status::InvalidArgument(
        "Prepare called more than once on the same iterator"));
    db_iter_->set_valid(false);
    return;
  }
  prepare_called_ = true;

  Status s = db_iter_->SetScanOptionsForPrepare(scan_opts);
  if (!s.ok()) {
    return;
  }

  const MultiScanArgs* pruning_scan_opts =
      scan_opts.HasBoundedScanRanges() ? &scan_opts : nullptr;
  s = EnsureInternalIteratorInitialized(pruning_scan_opts);
  if (!s.ok()) {
    return;
  }

  db_iter_->PrepareInternalChildren();
}

ArenaWrappedDBIter* NewArenaWrappedDbIterator(
    Env* env, const ReadOptions& read_options, ColumnFamilyHandleImpl* cfh,
    SuperVersion* sv, const SequenceNumber& sequence,
    ReadCallback* read_callback, DBImpl* db_impl, bool expose_blob_index,
    bool allow_refresh, bool allow_mark_memtable_for_flush) {
  ArenaWrappedDBIter* db_iter = new ArenaWrappedDBIter();
  ColumnFamilyData* cfd = cfh->cfd();
  db_iter->Init(env, read_options, cfh->cfd()->ioptions(),
                sv->mutable_cf_options, sv->current, sequence,
                sv->version_number, read_callback, cfh, expose_blob_index,
                allow_refresh,
                allow_mark_memtable_for_flush ? sv->mem : nullptr);
  if (allow_refresh && cfd != nullptr) {
    db_iter->StoreRefreshInfo(read_callback, expose_blob_index);
  }
  db_iter->StoreDeferredInitInfo(db_impl, cfd, sv, sequence,
                                 allow_mark_memtable_for_flush);

  return db_iter;
}

}  // namespace ROCKSDB_NAMESPACE
