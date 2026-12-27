//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "util/coro_utils.h"

#if defined(WITHOUT_COROUTINES) || (USE_COROUTINES && defined(WITH_COROUTINES))

namespace ROCKSDB_NAMESPACE {

DEFINE_SYNC_AND_ASYNC(Status, WritePreparedTxnDB::Get)
(const ReadOptions& _read_options, ColumnFamilyHandle* column_family,
 const Slice& key, PinnableSlice* value, std::string* timestamp) {
  if (_read_options.io_activity != Env::IOActivity::kUnknown &&
      _read_options.io_activity != Env::IOActivity::kGet) {
    CO_RETURN Status::InvalidArgument(
        "Can only call Get with `ReadOptions::io_activity` is "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kGet`");
  }
  if (timestamp) {
    CO_RETURN Status::NotSupported(
        "Get() that returns timestamp is not implemented");
  }
  ReadOptions read_options(_read_options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kGet;
  }

  CO_RETURN CO_AWAIT(GetImpl, read_options, column_family, key, value);
}

DEFINE_SYNC_AND_ASYNC(Status, WritePreparedTxnDB::GetEntity)
(const ReadOptions& options, ColumnFamilyHandle* column_family,
 const Slice& key, PinnableWideColumns* columns) {
  if (!column_family) {
    CO_RETURN Status::InvalidArgument(
        "Cannot call GetEntity without a column family handle");
  }
  if (!columns) {
    CO_RETURN Status::InvalidArgument(
        "Cannot call GetEntity without a PinnableWideColumns object");
  }
  if (options.io_activity != Env::IOActivity::kUnknown &&
      options.io_activity != Env::IOActivity::kGetEntity) {
    CO_RETURN Status::InvalidArgument(
        "Can only call GetEntity with `ReadOptions::io_activity` set to "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kGetEntity`");
  }
  ReadOptions read_options(options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kGetEntity;
  }
  columns->Reset();

  SequenceNumber min_uncommitted;
  SequenceNumber snap_seq;
  const SnapshotBackup backed_by_snapshot =
      AssignMinMaxSeqs(read_options.snapshot, &min_uncommitted, &snap_seq);
  WritePreparedTxnReadCallback callback(this, snap_seq, min_uncommitted,
                                        backed_by_snapshot);
  DBImpl::GetImplOptions get_impl_options;
  get_impl_options.column_family = column_family;
  get_impl_options.columns = columns;
  get_impl_options.callback = &callback;
  Status s = CO_AWAIT(db_impl_->GetImpl, read_options, key, get_impl_options);
  if (LIKELY(callback.valid() && ValidateSnapshot(callback.max_visible_seq(),
                                                  backed_by_snapshot))) {
    CO_RETURN s;
  }

  s.PermitUncheckedError();
  WPRecordTick(TXN_GET_TRY_AGAIN);
  CO_RETURN Status::TryAgain();
}

DEFINE_SYNC_AND_ASYNC(Status, WritePreparedTxnDB::GetEntity)
(const ReadOptions& options, const Slice& key,
 PinnableAttributeGroups* result) {
  if (!result) {
    CO_RETURN Status::InvalidArgument(
        "Cannot call GetEntity without PinnableAttributeGroups object");
  }
  Status s;
  const size_t num_column_families = result->size();
  if (options.io_activity != Env::IOActivity::kUnknown &&
      options.io_activity != Env::IOActivity::kGetEntity) {
    s = Status::InvalidArgument(
        "Can only call GetEntity with `ReadOptions::io_activity` set to "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kGetEntity`");
    for (size_t i = 0; i < num_column_families; ++i) {
      (*result)[i].SetStatus(s);
    }
    CO_RETURN s;
  }
  if (num_column_families == 0) {
    CO_RETURN s;
  }
  ReadOptions read_options(options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kGetEntity;
  }

  SequenceNumber min_uncommitted;
  SequenceNumber snap_seq;
  const SnapshotBackup backed_by_snapshot =
      AssignMinMaxSeqs(read_options.snapshot, &min_uncommitted, &snap_seq);

  for (size_t i = 0; i < num_column_families; ++i) {
    if (!(*result)[i].column_family()) {
      s = Status::InvalidArgument(
          "DB failed to query because one or more group(s) have null column "
          "family handle");
      (*result)[i].SetStatus(
          Status::InvalidArgument("Column family handle cannot be null"));
      break;
    }
  }
  if (!s.ok()) {
    for (size_t i = 0; i < num_column_families; ++i) {
      if ((*result)[i].status().ok()) {
        (*result)[i].SetStatus(
            Status::Incomplete("DB not queried due to invalid argument(s) in "
                               "one or more of the attribute groups"));
      }
    }
    CO_RETURN s;
  }

  for (size_t i = 0; i < num_column_families; ++i) {
    (*result)[i].Reset();
    PinnableWideColumns columns;
    WritePreparedTxnReadCallback callback(this, snap_seq, min_uncommitted,
                                          backed_by_snapshot);
    DBImpl::GetImplOptions get_impl_options;
    get_impl_options.column_family = (*result)[i].column_family();
    get_impl_options.columns = &columns;
    get_impl_options.callback = &callback;
    Status get_s =
        CO_AWAIT(db_impl_->GetImpl, read_options, key, get_impl_options);
    if (UNLIKELY(!callback.valid() ||
                 !ValidateSnapshot(callback.max_visible_seq(),
                                   backed_by_snapshot))) {
      // Snapshot validation failed for this column family. Surface TryAgain
      // for this attribute group only and leave the other column families'
      // results intact, matching the semantics of DBImpl::GetEntity.
      get_s.PermitUncheckedError();
      (*result)[i].SetStatus(Status::TryAgain());
      WPRecordTick(TXN_GET_TRY_AGAIN);
      continue;
    }
    (*result)[i].SetStatus(get_s);
    (*result)[i].SetColumns(std::move(columns));
  }
  CO_RETURN s;
}

DEFINE_SYNC_AND_ASYNC(Status, WritePreparedTxnDB::GetImpl)
(const ReadOptions& options, ColumnFamilyHandle* column_family,
 const Slice& key, PinnableSlice* value) {
  SequenceNumber min_uncommitted, snap_seq;
  const SnapshotBackup backed_by_snapshot =
      AssignMinMaxSeqs(options.snapshot, &min_uncommitted, &snap_seq);
  WritePreparedTxnReadCallback callback(this, snap_seq, min_uncommitted,
                                        backed_by_snapshot);
  bool* dont_care = nullptr;
  DBImpl::GetImplOptions get_impl_options;
  get_impl_options.column_family = column_family;
  get_impl_options.value = value;
  get_impl_options.value_found = dont_care;
  get_impl_options.callback = &callback;
  Status res = CO_AWAIT(db_impl_->GetImpl, options, key, get_impl_options);
  if (LIKELY(callback.valid() && ValidateSnapshot(callback.max_visible_seq(),
                                                  backed_by_snapshot))) {
    CO_RETURN res;
  }

  res.PermitUncheckedError();
  WPRecordTick(TXN_GET_TRY_AGAIN);
  CO_RETURN Status::TryAgain();
}

DEFINE_SYNC_AND_ASYNC(void, WritePreparedTxnDB::MultiGet)
(const ReadOptions& _read_options, const size_t num_keys,
 ColumnFamilyHandle** column_families, const Slice* keys, PinnableSlice* values,
 std::string* timestamps, Status* statuses, const bool /*sorted_input*/) {
  assert(values);

  Status status;
  if (_read_options.io_activity != Env::IOActivity::kUnknown &&
      _read_options.io_activity != Env::IOActivity::kMultiGet) {
    status = Status::InvalidArgument(
        "Can only call MultiGet with `ReadOptions::io_activity` is "
        "`Env::IOActivity::kUnknown` or `Env::IOActivity::kMultiGet`");
  }

  if (status.ok() && timestamps) {
    status = Status::NotSupported(
        "MultiGet() returning timestamps not implemented.");
  }

  if (!status.ok()) {
    for (size_t i = 0; i < num_keys; ++i) {
      statuses[i] = status;
    }
    CO_RETURN;
  }

  ReadOptions read_options(_read_options);
  if (read_options.io_activity == Env::IOActivity::kUnknown) {
    read_options.io_activity = Env::IOActivity::kMultiGet;
  }

  // Without ReadOptions::snapshot, each GetImpl call would pick its own read
  // sequence number, so a write that becomes visible between two lookups could
  // be seen by one key and not by the other. Read every key at one
  // registered snapshot instead. Registering it (rather than reusing a bare
  // sequence number) keeps flush and compaction from dropping the versions
  // that the snapshot sees, and keeps the commit-cache eviction from losing
  // the prepare-to-commit entries that decide visibility. The snapshot lives
  // in this frame, so it also covers the async variant while it is suspended.
  // A single-key batch needs no snapshot, because GetImpl already reads one
  // key at one sequence number.
  //
  // With DBOptions::row_cache, the batch keeps reading each key at its own
  // sequence number. A read with a snapshot keys its row-cache entries by the
  // snapshot sequence number, and a later hit replays the cached value at that
  // sequence number. While an older transaction is still prepared, the
  // WritePrepared visibility check can reject that replayed value, so the key
  // can read NotFound or an older value. Reads without a snapshot use row-cache
  // entries without a sequence number, so this problem does not apply to them.
  //
  // An ingestion can still reach only some keys of a batch: a file that keeps
  // sequence number 0 is visible to every snapshot, and each GetImpl call takes
  // the current SuperVersion. So the batch loads DBImpl's
  // ingestion_state_counter_ before the snapshot and again after the last key,
  // which is after its last SuperVersion reference (DBImpl::MultiGet() makes
  // its second load after its last SuperVersion reference, before it reads the
  // keys). The batch reads again when the first value is odd or the two values
  // differ. See kMaxBatchReadAttempts.
  //
  // The counter is loaded before GetSnapshotInternal(), which reads the
  // smallest uncommitted sequence number before it takes the snapshot. An
  // ingestion publishes a global sequence number while the counter is odd. So
  // an attempt whose snapshot got its smallest uncommitted sequence number
  // before that publish and its own sequence number after it always reads
  // again. Such a snapshot would hide the ingested keys, because an ingested
  // sequence number has no commit-cache entry.
  if (num_keys > 1 && read_options.snapshot == nullptr &&
      db_impl_->immutable_db_options().row_cache == nullptr) {
    for (int attempt = 1;; ++attempt) {
      const uint64_t counter_before =
          db_impl_->ingestion_state_counter_.load(std::memory_order_acquire);
      Status snapshot_status;
      // This batch reads again when an ingestion installs files during its
      // read, so ingestion may ignore its snapshot.
      SnapshotImpl* const snapshot = GetSnapshotInternal(
          /*for_ww_conflict_check=*/false, &snapshot_status,
          /*ignored_by_ingestion=*/true);
      if (UNLIKELY(!snapshot_status.ok())) {
        // See GetSnapshotInternal(bool, Status*, bool) for the two error cases.
        // An unbacked GetImpl returns TryAgain in a similar race, so the caller
        // can retry a TryAgain batch.
        assert(snapshot == nullptr);
        if (snapshot_status.IsTryAgain()) {
          WPRecordTick(TXN_GET_TRY_AGAIN);
        }
        std::fill_n(statuses, num_keys, snapshot_status);
        CO_RETURN;
      }
      assert(snapshot != nullptr);
      uint64_t counter_after;
      {
        // Release the snapshot before any wait below. The next attempt takes a
        // new snapshot, and while the batch waits, an idle snapshot would only
        // make flush and compaction keep old versions.
        ManagedSnapshot batch_snapshot(db_impl_, snapshot);
        read_options.snapshot = snapshot;
        for (size_t i = 0; i < num_keys; ++i) {
          statuses[i] = CO_AWAIT(GetImpl, read_options, column_families[i],
                                 keys[i], &values[i]);
          TEST_SYNC_POINT_CALLBACK("WritePreparedTxnDB::MultiGet:AfterKey", &i);
        }
        counter_after =
            db_impl_->ingestion_state_counter_.load(std::memory_order_acquire);
      }
      read_options.snapshot = nullptr;
      // An odd value means an ingestion was installing files when the batch
      // started; a different value means one was installed during the batch.
      if (LIKELY(counter_before % 2 == 0 && counter_after == counter_before)) {
        CO_RETURN;
      }
      // The attempt is rejected, so no value from its view may be returned.
      // The loop's policy: only OK, NotFound and Incomplete (a kBlockCacheTier
      // miss) are read again in a new attempt, because their result depends on
      // that view. Every other status (for example Corruption, IOError, Busy,
      // TryAgain or TimedOut) is treated as a hard error and ends the batch at
      // once: each such status stays at its key, and every other key gets
      // TryAgain. Some of these, such as Busy, could clear on a new read, but
      // the batch returns them so that the caller sees them and decides
      // whether to retry the call; a timeout from ReadOptions::deadline would
      // only repeat.
      bool hard_error = false;
      for (size_t i = 0; i < num_keys; ++i) {
        values[i].Reset();
        const Status& s = statuses[i];
        if (!s.ok() && !s.IsNotFound() && !s.IsIncomplete()) {
          hard_error = true;
        }
      }
      if (hard_error || attempt == kMaxBatchReadAttempts) {
        for (size_t i = 0; i < num_keys; ++i) {
          const Status& s = statuses[i];
          if (s.ok() || s.IsNotFound() || s.IsIncomplete()) {
            statuses[i] = Status::TryAgain();
          }
        }
        WPRecordTick(TXN_GET_TRY_AGAIN);
        CO_RETURN;
      }
      TEST_SYNC_POINT("WritePreparedTxnDB::MultiGet:Retry");
      WaitForIngestionInstall();
    }
  }

  for (size_t i = 0; i < num_keys; ++i) {
    statuses[i] = CO_AWAIT(GetImpl, read_options, column_families[i], keys[i],
                           &values[i]);
  }
}

}  // namespace ROCKSDB_NAMESPACE

#endif  // WITHOUT_COROUTINES || (USE_COROUTINES && WITH_COROUTINES)
