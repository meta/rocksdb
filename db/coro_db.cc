// Copyright (c) Meta Platforms, Inc. and affiliates.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/rocksdb_namespace.h"

#if USE_COROUTINES

#include <algorithm>
#include <array>
#include <cassert>
#include <coroutine>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "db/lookup_key.h"
#include "db/merge_context.h"
#include "folly/Executor.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/Coroutine.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/Nothrow.h"
#include "folly/coro/ViaIfAsync.h"
#include "folly/coro/WithAsyncStack.h"
#include "folly/executors/IOExecutor.h"
#include "folly/io/async/EventBase.h"
#include "folly/lang/MustUseImmediately.h"
#include "folly/tracing/AsyncStack.h"
#include "rocksdb/coro_db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/sst_file_reader.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/get_context.h"
#include "table/multiget_context.h"
#include "table/sst_file_reader_impl.h"
#include "test_util/sync_point.h"
#include "util/async_read_util.h"
#include "util/coro_stats_util.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Returns `db`'s native coroutine reads and their read executor, which is
// nullptr when `db` has no native coroutine reads.
std::pair<CoroDB*, folly::IOExecutor*> GetCoroReader(DB* db) {
  CoroDB* coro_db = db->GetCoroDB();
  if (coro_db == nullptr) {
    return {nullptr, nullptr};
  }
  auto* file_system = db->GetFileSystem();
  return {coro_db,
          file_system == nullptr ? nullptr : file_system->GetReadExecutor()};
}

// Awaits `read(reader)` with `stats_config` as the coroutine stats context.
template <typename T, typename Read, typename Reader>
folly::coro::Task<T> RunReadTask(CoroutineStatsConfig stats_config, Env* env,
                                 Read read, Reader* reader) {
  CoroutineStatsContextScope stats_scope(std::move(stats_config), env);
  co_return co_await folly::coro::co_nothrow(read(reader));
}

// Runs a CoroDB read. When the task starts, `get_reader()` returns the object
// that runs native coroutine reads and their read executor. The task runs
// `sync_read()` when there is no read EventBase, otherwise `read(reader)` on a
// read EventBase, inline when the awaiting coroutine's executor is that
// EventBase. CoroDB functions return this task rather than await it, so it
// adds no coroutine frame; an inline read also skips the RunReadTask() frame.
template <typename T, typename GetReader, typename Read, typename SyncRead>
folly::coro::Task<T> RunRead(Env* env, GetReader get_reader, Read read,
                             SyncRead sync_read) {
  auto* current_executor = co_await folly::coro::co_current_executor;
  auto [reader, read_executor] = get_reader();
  folly::EventBase* read_event_base = PickReadEventBase(read_executor);
  CoroutineStatsConfig stats_config = CaptureAndDisableCoroutineStatsConfig();
  if (read_event_base == nullptr) {
    CoroutineStatsContextScope stats_scope(
        WithoutAsyncReadCPUTime(std::move(stats_config)), env);
    co_return sync_read();
  }
  if (current_executor == read_event_base) {
    CoroutineStatsContextScope stats_scope(std::move(stats_config), env);
    co_return co_await folly::coro::co_nothrow(read(reader));
  }
  co_return co_await folly::coro::co_nothrow(folly::coro::co_withExecutor(
      folly::Executor::getKeepAliveToken(read_event_base),
      RunReadTask<T>(std::move(stats_config), env, std::move(read), reader)));
}
}  // namespace

folly::coro::Task<Status> CoroDB::CoGet(DB* db, const ReadOptions& options,
                                        ColumnFamilyHandle* column_family,
                                        const Slice& key, PinnableSlice* value,
                                        std::string* timestamp) {
  assert(db != nullptr);
  return RunRead<Status>(
      db->GetEnv(), [db] { return GetCoroReader(db); },
      [&options, column_family, &key, value, timestamp](CoroDB* coro_db) {
        return coro_db->GetCoroutine(options, column_family, key, value,
                                     timestamp);
      },
      [db, &options, column_family, &key, value, timestamp] {
        return db->Get(options, column_family, key, value, timestamp);
      });
}

folly::coro::Task<Status> CoroDB::CoGet(DB* db, const ReadOptions& options,
                                        ColumnFamilyHandle* column_family,
                                        const Slice& key, std::string* value,
                                        std::string* timestamp) {
  assert(value != nullptr);
  PinnableSlice pinnable_value(value);
  assert(!pinnable_value.IsPinned());
  Status status = co_await folly::coro::co_nothrow(
      CoGet(db, options, column_family, key, &pinnable_value, timestamp));
  if (status.ok() && pinnable_value.IsPinned()) {
    value->assign(pinnable_value.data(), pinnable_value.size());
  }
  co_return status;
}

folly::coro::Task<Status> CoroDB::CoGet(DB* db, const ReadOptions& options,
                                        const Slice& key, std::string* value) {
  assert(db != nullptr);
  return CoGet(db, options, db->DefaultColumnFamily(), key, value);
}

folly::coro::Task<Status> CoroDB::CoGet(DB* db, const ReadOptions& options,
                                        const Slice& key, std::string* value,
                                        std::string* timestamp) {
  assert(db != nullptr);
  return CoGet(db, options, db->DefaultColumnFamily(), key, value, timestamp);
}

folly::coro::Task<Status> CoroDB::CoGet(SstFileReader* reader,
                                        const ReadOptions& options,
                                        const Slice& key,
                                        PinnableSlice* value) {
  assert(reader != nullptr);
  SstFileReader::Rep* rep = reader->rep_.get();
  return RunRead<Status>(
      rep->options.env,
      [rep] { return std::make_pair(rep, rep->read_executor); },
      [&options, &key, value](SstFileReader::Rep* sst_rep) {
        return sst_rep->GetCoroutine(options, key, value);
      },
      [reader, &options, &key, value] {
        return reader->Get(options, key, value);
      });
}

folly::coro::Task<Status> CoroDB::CoGet(SstFileReader* reader,
                                        const ReadOptions& options,
                                        const Slice& key, std::string* value) {
  assert(value != nullptr);
  PinnableSlice pinnable_value(value);
  assert(!pinnable_value.IsPinned());
  Status status = co_await folly::coro::co_nothrow(
      CoGet(reader, options, key, &pinnable_value));
  if (status.ok() && pinnable_value.IsPinned()) {
    value->assign(pinnable_value.data(), pinnable_value.size());
  }
  co_return status;
}

// The state of one SstPointLookup. The late I/O handoff is described at
// BlockBasedTable::SupportsLateHandoff(). Get() builds the lookup state in
// place here, and the state must not move until the task from ReadPending()
// ends: GetContext keeps pointers to the MergeContext and to the covering
// tombstone sequence number next to it, the tail uses the LookupKey by
// reference, and the tail iterates the cursor's index iterator.
struct SstPointLookup::Impl {
  // What the task from ReadPending() must do.
  enum class Pending : uint8_t {
    // No lookup is pending.
    kNone,
    // Finish the lookup from the cursor (the late I/O handoff tail).
    kTail,
    // Run CoroDB::CoGet(), for a file without the late I/O handoff.
    kBaseCoGet,
  };

  // The per-lookup objects of SstFileReader::Get() (see
  // SstFileReader::Rep::Get() in table/sst_file_reader_sync_and_async.h),
  // built the same way.
  struct LookupState {
    LookupState(const SstFileReader::Rep& rep, const Slice& key,
                PinnableSlice* value)
        : get_context(rep.ioptions.internal_comparator.user_comparator(),
                      rep.ioptions.merge_operator.get(), nullptr /* logger */,
                      rep.ioptions.stats, GetContext::kNotFound, key, value,
                      nullptr /* columns */, nullptr /* timestamp */,
                      nullptr /* value_found */, &merge_context, true,
                      &max_covering_tombstone_seq, rep.ioptions.clock),
          lkey(key, kMaxSequenceNumber) {}

    MergeContext merge_context;
    SequenceNumber max_covering_tombstone_seq = 0;
    GetContext get_context;
    LookupKey lkey;
  };

  explicit Impl(SstFileReader* r) : reader(r) {}

  // Releases the state of the last lookup, including its index iterator.
  void Reset() {
    cursor.reset();
    state.reset();
    pending = Pending::kNone;
  }

  // Saves the arguments of a lookup that Get() leaves pending. Only a pending
  // lookup stores a ReadOptions copy in this object. The first phase makes its
  // own short-lived kBlockCacheTier copy for each key that the filter does not
  // reject.
  void SetPending(Pending p, const ReadOptions& ro, const Slice& k,
                  PinnableSlice* v) {
    pending = p;
    options = ro;
    key = k;
    value = v;
  }

  // Maps the result of the lookup to the status of SstFileReader::Get(), as
  // SstFileReader::Rep::Get() does. Change both together.
  Status FinishGet(Status status) {
    GetContext& get_context = state->get_context;
    get_context.ReportCounters();
    if (status.ok()) {
      switch (get_context.State()) {
        case GetContext::kFound:
          break;
        case GetContext::kNotFound:
        case GetContext::kDeleted:
          status = Status::NotFound();
          break;
        case GetContext::kMerge:
          status = Status::MergeInProgress();
          break;
        case GetContext::kCorrupt:
        case GetContext::kUnexpectedBlobIndex:
        case GetContext::kMergeOperatorFailed:
          status = Status::Corruption();
          break;
      }
    }
    return status;
  }

  static folly::coro::Task<Status> RunPending(Impl* impl, Pending pending);

  SstFileReader* const reader;
  // The arguments of the pending lookup. Get() sets them only when it returns
  // false. The ReadOptions copy is shallow, so everything that it points to
  // belongs to the caller.
  ReadOptions options;
  Slice key;
  PinnableSlice* value = nullptr;
  std::optional<LookupState> state;
  std::optional<LateHandoffCursor> cursor;
  // Set by a Get() that returns false. Cleared by ReadPending(), and through
  // Reset() by the next Get() and at the end of a tail task.
  Pending pending = Pending::kNone;
  // True while the task from ReadPending() runs, to catch a Get() that the
  // contract forbids.
  bool task_running = false;
};

SstPointLookup::SstPointLookup(SstFileReader* reader)
    : impl_(std::make_unique<Impl>(reader)) {
  assert(reader != nullptr);
}

SstPointLookup::~SstPointLookup() { assert(!impl_->task_running); }

bool SstPointLookup::Get(const ReadOptions& options, const Slice& key,
                         PinnableSlice* value, Status* status) {
  Impl& impl = *impl_;
  assert(!impl.task_running);
  impl.Reset();
  SstFileReader::Rep* rep = impl.reader->rep_.get();
  if (options.read_tier == kBlockCacheTier || rep->read_executor == nullptr) {
    // No storage read can move to the read executor: run the synchronous
    // lookup, as CoroDB::CoGet() does without a read executor.
    *status = impl.reader->Get(options, key, value);
    return true;
  }
  BlockBasedTable* table = rep->late_handoff_table;
  if (table == nullptr) {
    // The file does not support the late I/O handoff. The task runs the whole
    // lookup with CoroDB::CoGet().
    impl.SetPending(Impl::Pending::kBaseCoGet, options, key, value);
    return false;
  }
  value->Reset();
  impl.state.emplace(*rep, key, value);
  bool pending = false;
  Status s = table->GetLateHandoffFirstPhase(
      options, impl.state->lkey.internal_key(), &impl.state->get_context,
      rep->moptions.prefix_extractor.get(), &impl.cursor, &pending);
  // The first phase returns OK when it leaves the lookup pending.
  assert(!pending || s.ok());
  if (pending && s.ok()) {
    impl.SetPending(Impl::Pending::kTail, options, key, value);
    return false;
  }
  *status = impl.FinishGet(std::move(s));
  impl.Reset();
  return true;
}

folly::coro::Task<Status> SstPointLookup::ReadPending() {
  TEST_SYNC_POINT("SstPointLookup::ReadPending");
  const Impl::Pending pending = impl_->pending;
  if (pending == Impl::Pending::kNone) {
    // No Get() returned false since the last ReadPending(), or Get() returned
    // true.
    assert(false);
    return []() -> folly::coro::Task<Status> {
      co_return Status::InvalidArgument(
          "SstPointLookup::ReadPending() without a pending Get()");
    }();
  }
  // A second ReadPending() for the same Get() takes the branch above.
  impl_->pending = Impl::Pending::kNone;
  return Impl::RunPending(impl_.get(), pending);
}

folly::coro::Task<Status> SstPointLookup::Impl::RunPending(Impl* impl,
                                                           Pending pending) {
  impl->task_running = true;
  SCOPE_EXIT { impl->task_running = false; };
  if (pending == Pending::kBaseCoGet) {
    co_return co_await folly::coro::co_nothrow(
        CoroDB::CoGet(impl->reader, impl->options, impl->key, impl->value));
  }
  assert(pending == Pending::kTail);
  SstFileReader::Rep* rep = impl->reader->rep_.get();
  // Pick the read EventBase only now, at the miss, then run the tail there, or
  // inline when the caller already runs on it or the executor has none.
  folly::EventBase* read_event_base = PickReadEventBase(rep->read_executor);
  auto* current_executor = co_await folly::coro::co_current_executor;
  // As CoroDB::CoGet() does, capture and disable the stats configuration of
  // the starting thread, and install it in the task that runs the tail.
  CoroutineStatsConfig stats_config = CaptureAndDisableCoroutineStatsConfig();
  assert(impl->cursor.has_value());
  // The tail keeps a reference to the key, so it must live in this frame.
  const Slice internal_key = impl->state->lkey.internal_key();
  // The tail gets the caller's ReadOptions, which may read from storage.
  folly::coro::Task<Status> tail = RunReadTask<Status>(
      std::move(stats_config), rep->options.env,
      [impl, &internal_key](BlockBasedTable* table) {
        return table->GetLateHandoffTailFromCursor(impl->options, internal_key,
                                                   &impl->state->get_context,
                                                   &*impl->cursor);
      },
      rep->late_handoff_table);
  Status status;
  if (read_event_base == nullptr || read_event_base == current_executor) {
    status = co_await folly::coro::co_nothrow(std::move(tail));
  } else {
    TEST_SYNC_POINT("SstPointLookup::ReadPending:Handoff");
    status = co_await folly::coro::co_nothrow(folly::coro::co_withExecutor(
        folly::Executor::getKeepAliveToken(read_event_base), std::move(tail)));
  }
  status = impl->FinishGet(std::move(status));
  impl->Reset();
  co_return status;
}

folly::coro::Task<Status> CoroDB::CoGetEntity(DB* db,
                                              const ReadOptions& options,
                                              ColumnFamilyHandle* column_family,
                                              const Slice& key,
                                              PinnableWideColumns* columns) {
  assert(db != nullptr);
  return RunRead<Status>(
      db->GetEnv(), [db] { return GetCoroReader(db); },
      [&options, column_family, &key, columns](CoroDB* coro_db) {
        return coro_db->GetEntityCoroutine(options, column_family, key,
                                           columns);
      },
      [db, &options, column_family, &key, columns] {
        return db->GetEntity(options, column_family, key, columns);
      });
}

folly::coro::Task<Status> CoroDB::CoGetEntity(DB* db,
                                              const ReadOptions& options,
                                              const Slice& key,
                                              PinnableWideColumns* columns) {
  assert(db != nullptr);
  return CoGetEntity(db, options, db->DefaultColumnFamily(), key, columns);
}

folly::coro::Task<Status> CoroDB::CoGetEntity(DB* db,
                                              const ReadOptions& options,
                                              const Slice& key,
                                              PinnableAttributeGroups* result) {
  assert(db != nullptr);
  return RunRead<Status>(
      db->GetEnv(), [db] { return GetCoroReader(db); },
      [&options, &key, result](CoroDB* coro_db) {
        return coro_db->GetEntityCoroutine(options, key, result);
      },
      [db, &options, &key, result] {
        return db->GetEntity(options, key, result);
      });
}

folly::coro::Task<std::vector<Status>> CoroDB::CoMultiGet(
    DB* db, const ReadOptions& options,
    const std::vector<ColumnFamilyHandle*>& column_families,
    const std::vector<Slice>& keys, std::vector<std::string>* values,
    std::vector<std::string>* timestamps) {
  const size_t num_keys = keys.size();
  std::vector<Status> statuses(num_keys);
  std::vector<PinnableSlice> pinnable_values(num_keys);

  values->resize(num_keys);
  if (timestamps != nullptr) {
    timestamps->resize(num_keys);
  }
  co_await folly::coro::co_nothrow(CoMultiGet(
      db, options, num_keys,
      const_cast<ColumnFamilyHandle**>(column_families.data()), keys.data(),
      pinnable_values.data(),
      timestamps == nullptr ? nullptr : timestamps->data(), statuses.data(),
      /*sorted_input=*/false));
  for (size_t i = 0; i < num_keys; ++i) {
    if (statuses[i].ok()) {
      (*values)[i].assign(pinnable_values[i].data(), pinnable_values[i].size());
    }
  }
  co_return statuses;
}

folly::coro::Task<std::vector<Status>> CoroDB::CoMultiGet(
    DB* db, const ReadOptions& options, const std::vector<Slice>& keys,
    std::vector<std::string>* values, std::vector<std::string>* timestamps) {
  assert(db != nullptr);
  std::vector<ColumnFamilyHandle*> column_families(keys.size(),
                                                   db->DefaultColumnFamily());
  co_return co_await folly::coro::co_nothrow(
      CoMultiGet(db, options, column_families, keys, values, timestamps));
}

folly::coro::Task<std::vector<Status>> CoroDB::CoMultiGet(
    SstFileReader* reader, const ReadOptions& options,
    const std::vector<Slice>& keys, std::vector<PinnableSlice>* values) {
  assert(reader != nullptr);
  SstFileReader::Rep* rep = reader->rep_.get();
  return RunRead<std::vector<Status>>(
      rep->options.env,
      [rep] { return std::make_pair(rep, rep->read_executor); },
      [&options, &keys, values](SstFileReader::Rep* sst_rep) {
        return sst_rep->MultiGetCoroutine(options, keys, values);
      },
      [reader, &options, &keys, values] {
        return reader->MultiGet(options, keys, values);
      });
}

folly::coro::Task<std::vector<Status>> CoroDB::CoMultiGet(
    SstFileReader* reader, const ReadOptions& options,
    const std::vector<Slice>& keys, std::vector<std::string>* values) {
  std::vector<PinnableSlice> pinnable_values;
  std::vector<Status> statuses = co_await folly::coro::co_nothrow(
      CoMultiGet(reader, options, keys, &pinnable_values));
  values->resize(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    if (statuses[i].ok()) {
      (*values)[i].assign(pinnable_values[i].data(), pinnable_values[i].size());
    }
  }
  co_return statuses;
}

folly::coro::Task<void> CoroDB::CoMultiGet(
    DB* db, const ReadOptions& options, size_t num_keys,
    ColumnFamilyHandle** column_families, const Slice* keys,
    PinnableSlice* values, std::string* timestamps, Status* statuses,
    bool sorted_input) {
  assert(db != nullptr);
  return RunRead<void>(
      db->GetEnv(), [db] { return GetCoroReader(db); },
      [&options, num_keys, column_families, keys, values, timestamps, statuses,
       sorted_input](CoroDB* coro_db) {
        return coro_db->MultiGetCoroutine(options, num_keys, column_families,
                                          keys, values, timestamps, statuses,
                                          sorted_input);
      },
      [db, &options, num_keys, column_families, keys, values, timestamps,
       statuses, sorted_input] {
        db->MultiGet(options, num_keys, column_families, keys, values,
                     timestamps, statuses, sorted_input);
      });
}

folly::coro::Task<void> CoroDB::CoMultiGet(
    DB* db, const ReadOptions& options, ColumnFamilyHandle* column_family,
    size_t num_keys, const Slice* keys, PinnableSlice* values,
    std::string* timestamps, Status* statuses, bool sorted_input) {
  if (num_keys > MultiGetContext::MAX_BATCH_SIZE) {
    std::vector<ColumnFamilyHandle*> column_families(num_keys, column_family);
    co_await folly::coro::co_nothrow(
        CoMultiGet(db, options, num_keys, column_families.data(), keys, values,
                   timestamps, statuses, sorted_input));
  } else {
    std::array<ColumnFamilyHandle*, MultiGetContext::MAX_BATCH_SIZE>
        column_families;
    std::fill(column_families.begin(), column_families.begin() + num_keys,
              column_family);
    co_await folly::coro::co_nothrow(
        CoMultiGet(db, options, num_keys, column_families.data(), keys, values,
                   timestamps, statuses, sorted_input));
  }
}

}  // namespace ROCKSDB_NAMESPACE

#endif  // USE_COROUTINES
