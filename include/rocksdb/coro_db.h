//  Copyright (c) Meta Platforms, Inc. and affiliates.
//
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "folly/coro/Task.h"
#include "rocksdb/attribute_groups.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {

template <typename Base>
class CoroStackableDBBase;
class SstFileReader;

// EXPERIMENTAL native coroutine read interface.
//
// Using this interface requires Folly to be available and RocksDB to be built
// with USE_COROUTINES=1.
//
// These are the coroutine counterparts to DB::GetAsync() and
// DB::MultiGetAsync(). See those APIs for the shared read, input/output
// lifetime, and concurrency contract. Task completion takes the place of
// OnComplete for those requirements.
//
// The returned tasks are lazy: no read begins until a task is awaited or
// started.
//
// The reads in this interface, including those of an SstFileReader, run
// native coroutine reads on an EventBase of the FileSystem's read executor
// (FileSystem::GetReadExecutor()). When awaited by a coroutine whose executor
// is one of those EventBases, a read runs on that EventBase without
// rescheduling, and a read that needs no I/O does not give up the EventBase:
// other work on it waits until the awaiting coroutine yields. The reads use
// the synchronous DB or SstFileReader API when native coroutine reads or a
// read executor are unavailable.
//
// STATS:
// CoGet() and CoMultiGet() populate TLS with stats for only that operation.
// Set the desired stats configuration on the thread that starts or awaits each
// task. Starting the task captures that configuration and resets it to
// disabled. SetAsyncReadCPUTimeEnabled() (rocksdb/perf_level.h) is part of
// that configuration.
// They can resume their callers on a different thread, so reading TLS after
// awaiting them is not valid. To consume coroutine stats, override the
// protected CoroStackableDB hook and copy the TLS values immediately after
// awaiting the wrapped operation, before suspending again.
//
// Stats are generally more expensive in coroutine APIs than sync counterpart
// due to request context overhead. For optimal performance when stats are not
// needed, set PerfLevel::kDisable and disable I/O stats with
// get_iostats_context()->disable_iostats = true before each read request.
class CoroDB {
 public:
  virtual ~CoroDB() = default;

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         ColumnFamilyHandle* column_family,
                                         const Slice& key, PinnableSlice* value,
                                         std::string* timestamp);

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         ColumnFamilyHandle* column_family,
                                         const Slice& key, std::string* value,
                                         std::string* timestamp);

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         ColumnFamilyHandle* column_family,
                                         const Slice& key,
                                         PinnableSlice* value) {
    return CoGet(db, options, column_family, key, value,
                 /*timestamp=*/nullptr);
  }

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         ColumnFamilyHandle* column_family,
                                         const Slice& key, std::string* value) {
    return CoGet(db, options, column_family, key, value,
                 /*timestamp=*/nullptr);
  }

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         const Slice& key, std::string* value);

  static folly::coro::Task<Status> CoGet(DB* db, const ReadOptions& options,
                                         const Slice& key, std::string* value,
                                         std::string* timestamp);

  static folly::coro::Task<Status> CoGet(SstFileReader* reader,
                                         const ReadOptions& options,
                                         const Slice& key,
                                         PinnableSlice* value);

  static folly::coro::Task<Status> CoGet(SstFileReader* reader,
                                         const ReadOptions& options,
                                         const Slice& key, std::string* value);

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      DB* db, const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      const std::vector<Slice>& keys, std::vector<std::string>* values,
      std::vector<std::string>* timestamps);

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      DB* db, const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      const std::vector<Slice>& keys, std::vector<std::string>* values) {
    return CoMultiGet(db, options, column_families, keys, values,
                      /*timestamps=*/nullptr);
  }

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      DB* db, const ReadOptions& options, const std::vector<Slice>& keys,
      std::vector<std::string>* values) {
    return CoMultiGet(db, options, keys, values, /*timestamps=*/nullptr);
  }

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      DB* db, const ReadOptions& options, const std::vector<Slice>& keys,
      std::vector<std::string>* values, std::vector<std::string>* timestamps);

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      SstFileReader* reader, const ReadOptions& options,
      const std::vector<Slice>& keys, std::vector<PinnableSlice>* values);

  static folly::coro::Task<std::vector<Status>> CoMultiGet(
      SstFileReader* reader, const ReadOptions& options,
      const std::vector<Slice>& keys, std::vector<std::string>* values);

  static folly::coro::Task<void> CoMultiGet(
      DB* db, const ReadOptions& options, size_t num_keys,
      ColumnFamilyHandle** column_families, const Slice* keys,
      PinnableSlice* values, std::string* timestamps, Status* statuses,
      bool sorted_input = false);

  static folly::coro::Task<void> CoMultiGet(
      DB* db, const ReadOptions& options, ColumnFamilyHandle* column_family,
      size_t num_keys, const Slice* keys, PinnableSlice* values,
      std::string* timestamps, Status* statuses, bool sorted_input = false);

  static folly::coro::Task<void> CoMultiGet(DB* db, const ReadOptions& options,
                                            ColumnFamilyHandle* column_family,
                                            size_t num_keys, const Slice* keys,
                                            PinnableSlice* values,
                                            Status* statuses,
                                            bool sorted_input = false) {
    return CoMultiGet(db, options, column_family, num_keys, keys, values,
                      /*timestamps=*/nullptr, statuses, sorted_input);
  }

  static folly::coro::Task<void> CoMultiGet(
      DB* db, const ReadOptions& options, size_t num_keys,
      ColumnFamilyHandle** column_families, const Slice* keys,
      PinnableSlice* values, Status* statuses, bool sorted_input = false) {
    return CoMultiGet(db, options, num_keys, column_families, keys, values,
                      /*timestamps=*/nullptr, statuses, sorted_input);
  }

  static folly::coro::Task<Status> CoGetEntity(
      DB* db, const ReadOptions& options, ColumnFamilyHandle* column_family,
      const Slice& key, PinnableWideColumns* columns);

  static folly::coro::Task<Status> CoGetEntity(DB* db,
                                               const ReadOptions& options,
                                               const Slice& key,
                                               PinnableWideColumns* columns);

  static folly::coro::Task<Status> CoGetEntity(DB* db,
                                               const ReadOptions& options,
                                               const Slice& key,
                                               PinnableAttributeGroups* result);

 protected:
  friend class DB;
  template <typename Base>
  friend class CoroStackableDBBase;

  // Reads key and completes after populating value and the optional timestamp.
  // The returned Status describes the operation and its outputs.
  virtual folly::coro::Task<Status> GetCoroutine(
      const ReadOptions& options, ColumnFamilyHandle* column_family,
      const Slice& key, PinnableSlice* value, std::string* timestamp) = 0;

  // Reads num_keys keys and completes after populating all per-key statuses,
  // values, and optional timestamps. There is no aggregate Status.
  virtual folly::coro::Task<void> MultiGetCoroutine(
      const ReadOptions& options, size_t num_keys,
      ColumnFamilyHandle** column_families, const Slice* keys,
      PinnableSlice* values, std::string* timestamps, Status* statuses,
      bool sorted_input) = 0;

  virtual folly::coro::Task<Status> GetEntityCoroutine(
      const ReadOptions& options, ColumnFamilyHandle* column_family,
      const Slice& key, PinnableWideColumns* columns) = 0;

  virtual folly::coro::Task<Status> GetEntityCoroutine(
      const ReadOptions& options, const Slice& key,
      PinnableAttributeGroups* result) = 0;
};

// EXPERIMENTAL: this API may change or be removed.
//
// A point lookup in one SstFileReader. Unlike CoroDB reads, for a supported
// file it runs on the calling thread and makes a coroutine only when it must
// read a data block from storage.
//
// Background: CoroDB::CoGet(SstFileReader*) is a coroutine, so every lookup,
// including a block cache hit or a Bloom filter rejection, creates a coroutine
// frame, and usually runs on the read executor (FileSystem::GetReadExecutor())
// when the file system has one. A server that mostly serves such lookups can
// instead call Get() here. For a supported file (see below), it creates no
// coroutine and does not touch the read executor unless the lookup needs a data
// block that is not in the block cache.
//
// Use:
// 1. Create one SstPointLookup for each lookup that can be in flight at the
//    same time (for example, one per request slot), and reuse it. Different
//    SstPointLookup objects on one reader may run at the same time on
//    different threads; they only read the shared reader state.
// 2. Call Get(). If it returns true, the result is final.
// 3. If it returns false, either call ReadPending() once and await the task
//    before the next Get() on this object, or drop the lookup: do not start
//    its task (an unstarted task may be destroyed), and the next Get()
//    discards the pending lookup. For a supported file, the task reads the
//    missed block without a block cache lookup before the read. It reads on one
//    EventBase of the read executor (with io_uring when that EventBase has it),
//    or inline when the caller already runs on that EventBase or the executor
//    gives none. It finishes the lookup from the position that Get() reached,
//    without a second filter check or index seek. If the lookup moves on to a
//    later data block, it looks up that block in the block cache, as Get()
//    does. Then the task resumes the caller on its own executor.
//
// Supported files: the table factory of the SstFileReader's Options opens the
// file with the built-in block-based table reader, as the factory of
// NewBlockBasedTableFactory() does. A reader of another type, including one
// that wraps the block-based reader, is not supported. The Options set
// BlockBasedTableOptions::cache_index_and_filter_blocks = false, do not set
// Options::allow_mmap_reads, and use a comparator without user-defined
// timestamps; and the file has no kTwoLevelIndexSearch index, no partitioned
// filter and no embedded blob values, and the reader has not loaded a
// user-defined index for the file (it loads one only when
// BlockBasedTableOptions::user_defined_index_factory is set, index_mode is not
// kStandardOnly, and the file has a usable index block of that name). Get()
// takes the read executor path only for such a file, when the reader has a
// read executor and ReadOptions::read_tier is not kBlockCacheTier. Otherwise:
// - With kBlockCacheTier or without a read executor, Get() runs
//   SstFileReader::Get() and returns true.
// - For other files, Get() returns false at once, before any lookup work, and
//   the task runs CoroDB::CoGet(SstFileReader*), which does the whole lookup on
//   an EventBase of the read executor (inline when the caller already runs on
//   it, and synchronously on the caller when the executor gives no EventBase).
// A miss in the primary block cache can block Get() on a secondary cache read,
// as it can block SstFileReader::Get() with kBlockCacheTier.
//
// The task reads the missed block without a block cache lookup before the read.
// So when several lookups miss the same block at about the same time, a task
// that waited for the read executor reads the block even if another lookup
// inserted it meanwhile. Inserting the block over the existing entry can count
// as BLOCK_CACHE_DATA_ADD_REDUNDANT. When the block cache has
// strict_capacity_limit and the entries in use leave no room for a second copy
// of the block, that insert fails with MemoryLimit. When the read of the missed
// block returns MemoryLimit (in practice, because its insert failed), the task
// looks up the block in the block cache once more, and uses the cached copy if
// it is still there. For that block, it returns MemoryLimit only when the block
// is not in the cache, as SstFileReader::Get() does when its own insert fails.
//
// Example, in a coroutine that runs on the caller's executor:
//   SstPointLookup lookup(&reader);  // one per in-flight lookup, reused
//   PinnableSlice value;
//   Status s;
//   if (!lookup.Get(ReadOptions(), key, &value, &s)) {
//     s = co_await lookup.ReadPending();
//   }
//
// Contract:
// - One SstPointLookup runs one lookup at a time, and is not thread-safe.
// - After a Get() that returned false, callers must keep the reader, this
//   object, `key` and `value` alive until the task from ReadPending() ends.
//   Get() then keeps a shallow copy of `options`, so everything that `options`
//   points to must stay valid as well. For example, the storage read uses
//   `request_id`, `io_debug_context` and `read_scoped_block_buffer_provider`,
//   and the lookup of a file with user-defined timestamps can read
//   `timestamp`. The reader must not open another file in that time.
// - Callers must not read or reset `*value` until the task ends.
// - The task may be destroyed without being started, and such a task may
//   outlive this object, `key` and `value`. If the task is never started,
//   nothing needs to stay alive for it: the next Get() or the destructor frees
//   only this object's own lookup state. A started task cannot be cancelled.
// - ReadPending() after a Get() that returned true, a second ReadPending() for
//   one Get(), or a ReadPending() with no Get() is a bug: it fails an assert
//   in debug builds, and in release builds it returns a task that returns
//   InvalidArgument.
// - Starting a task after a later Get() on this object, calling Get() while the
//   task runs, or destroying this object while the task runs is undefined
//   behavior.
// - Await the task from a coroutine that runs on an executor. The caller
//   resumes on that executor.
//
// Snapshots: like SstFileReader::Get(), the lookup ignores
// ReadOptions::snapshot and returns the newest entry for the key.
//
// Stats: Get() records PerfContext and IOStatsContext counts on the calling
// thread, as SstFileReader::Get() does, and does not change the stats
// configuration. The task follows the STATS rules of CoroDB above. Starting it
// captures the stats configuration of the thread and resets it to disabled. Its
// work on the read executor runs with the captured configuration, as in
// CoroDB::CoGet(). This includes the async-read CPU time setting
// (SetAsyncReadCPUTimeEnabled()), which then times only the work of the task.
// Reading thread-local stats after awaiting the task is not valid. Starting the
// task can replace the PerfContext and IOStatsContext of the thread, so copy
// the counts of Get() before starting a task.
//
// Statistics tickers count the whole lookup. For a supported file, a dropped
// lookup reports its Bloom filter check, but not the block cache tickers of its
// Get() or a Bloom filter true positive. For other files, Get() does no lookup
// work before it returns false, and the task is CoroDB::CoGet().
//
// Memory: each object holds the state of one lookup (including a ReadOptions
// copy, a copy of the key and an index iterator), about 1.8 KB in total (an
// estimate for 64-bit builds), plus the merge operands of a pending lookup.
class SstPointLookup {
 public:
  explicit SstPointLookup(SstFileReader* reader);
  ~SstPointLookup();
  SstPointLookup(const SstPointLookup&) = delete;
  SstPointLookup& operator=(const SstPointLookup&) = delete;
  SstPointLookup(SstPointLookup&&) = delete;
  SstPointLookup& operator=(SstPointLookup&&) = delete;

  // Looks up `key`. Returns true when the result is final: `*status` and
  // `*value` are set as SstFileReader::Get() sets them. With a read executor
  // and a read_tier other than kBlockCacheTier, returns false when the lookup
  // needs a storage read, or when the file is not supported; then `*status` is
  // not set, `*value` is unspecified until the task ends or the next Get(), and
  // the caller calls ReadPending() to finish the lookup, or drops it (see Use
  // step 3).
  bool Get(const ReadOptions& options, const Slice& key, PinnableSlice* value,
           Status* status);

  // Returns the task that finishes the lookup that the last Get() left
  // pending. Call it at most once for each Get() that returned false; a caller
  // may drop the lookup instead (see Use step 3). The task returns the status
  // of the lookup and sets the value given to Get().
  folly::coro::Task<Status> ReadPending();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace ROCKSDB_NAMESPACE
