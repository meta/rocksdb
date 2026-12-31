// Copyright (c) Meta Platforms, Inc. and affiliates.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/rocksdb_namespace.h"

#if USE_COROUTINES

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdio>
#include <exception>
#include <memory>
#include <utility>
#include <vector>

#include "folly/CancellationToken.h"
#include "folly/ExceptionWrapper.h"
#include "folly/Executor.h"
#include "folly/Try.h"
#include "folly/coro/CurrentExecutor.h"
#include "folly/coro/Nothrow.h"
#include "folly/coro/Result.h"
#include "folly/executors/IOExecutor.h"
#include "folly/io/async/EventBase.h"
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

// Runs the read synchronously without a read executor, or when the executor
// offers no EventBase to a thread that has not used it yet. Runs it inline
// when the awaiting coroutine's executor is the thread's own EventBase of the
// read executor, under that coroutine's keep-alive token. Otherwise drives it
// on the caller's executor through CallerExecutorRead, which picks an
// EventBase for each step's file reads. A thread's first pick only finds out
// whether the executor offers an EventBase and records which one, if any, the
// thread runs, so its token is dropped.
template <typename T, typename GetReader, typename Read, typename SyncRead>
folly::coro::Task<T> RunRead(Env* env, GetReader get_reader, Read read,
                             SyncRead sync_read) {
  auto* current_executor = co_await folly::coro::co_current_executor;
  auto [reader, read_executor] = get_reader();
  CoroutineStatsConfig stats_config = CaptureAndDisableCoroutineStatsConfig();
  if (read_executor == nullptr ||
      (CurrentThreadOwnReadEventBase().executor != read_executor &&
       !PickReadEventBase(read_executor))) {
    CoroutineStatsContextScope stats_scope(
        WithoutAsyncReadCPUTime(std::move(stats_config)), env);
    co_return sync_read();
  }
  // A copy, so the frame keeps no reference to thread-local state.
  const OwnReadEventBase own = CurrentThreadOwnReadEventBase();
  folly::Try<T> result;
  {
    CoroutineStatsContextScope stats_scope(std::move(stats_config), env);
    if (own.executor == read_executor && own.event_base == current_executor) {
      // The awaiting coroutine's executor holds a token for this EventBase.
      co_return co_await folly::coro::co_nothrow(read(reader));
    }

    folly::coro::Task<T> task = read(reader);
    CallerExecutorRead queue(read_executor);
    const folly::CancellationToken& token =
        co_await folly::coro::co_current_cancellation_token;

    // RunRead() stays on the caller's executor. Binding the read task to queue
    // routes the child's continuations to the loop below. The baton signals
    // that a step can run. Only on_complete signals that the whole read ended.
    auto on_complete = [&](folly::Try<T>&& value) {
      result = std::move(value);
      queue.Finish();
    };

    try {
      // A memtable hit can call on_complete inline and skip the loop. If the
      // child suspends for I/O, startInlineUnsafe() returns to RunStep(), which
      // sends the deferred file reads to the read EventBase.
      queue.RunStep([&] {
        folly::coro::co_withExecutor(folly::Executor::getKeepAliveToken(queue),
                                     std::move(task))
            .startInlineUnsafe(on_complete, token);
      });

      while (!queue.finished()) {
        stats_scope.LeaveThread();
        co_await queue.batch_baton();
        stats_scope.EnterThread();
        queue.RunReadySteps();
      }
    } catch (...) {
      std::fputs(
          "RocksDB failed to drive a CoroDB read. Terminating because "
          "unwinding could free state still in use by read callbacks.\n",
          stderr);
      const folly::exception_wrapper error = folly::current_exception_wrapper();
      if (const std::exception* e = error.get_exception()) {
        std::fprintf(stderr, "Exception: %s\n", e->what());
      }
      std::fflush(stderr);
      std::terminate();
    }
  }
  // A child exception is safe to propagate once its callbacks are done.
  // co_result passes it on without a rethrow. The block above destroys the
  // queue and the stats scope first: co_yield keeps the frame's locals.
  co_yield folly::coro::co_result(std::move(result));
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
