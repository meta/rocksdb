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
#include <utility>
#include <vector>

#include "folly/Executor.h"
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
#include "table/multiget_context.h"
#include "table/sst_file_reader_impl.h"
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
  CoroutineStatsConfig stats_config = CaptureAndDisableCoroutineStatsConfig();
  // A read awaited on the calling thread's own EventBase needs no token of its
  // own: the awaiting coroutine's executor holds one.
  const OwnReadEventBase& own = CurrentThreadOwnReadEventBase();
  folly::Executor::KeepAlive<folly::EventBase> read_event_base;
  if (own.executor != read_executor || own.event_base != current_executor) {
    read_event_base = PickReadEventBase(read_executor);
    if (!read_event_base) {
      CoroutineStatsContextScope stats_scope(
          WithoutAsyncReadCPUTime(std::move(stats_config)), env);
      co_return sync_read();
    }
    if (read_event_base.get() != current_executor) {
      co_return co_await folly::coro::co_nothrow(folly::coro::co_withExecutor(
          std::move(read_event_base),
          RunReadTask<T>(std::move(stats_config), env, std::move(read),
                         reader)));
    }
  }
  CoroutineStatsContextScope stats_scope(std::move(stats_config), env);
  co_return co_await folly::coro::co_nothrow(read(reader));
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
