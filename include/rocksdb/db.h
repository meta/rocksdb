// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/attribute_groups.h"
#include "rocksdb/block_cache_trace_writer.h"
#include "rocksdb/fence.h"
#include "rocksdb/iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/multi_scan.h"
#include "rocksdb/options.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/thread_status.h"
#include "rocksdb/types.h"
#include "rocksdb/user_write_callback.h"
#include "rocksdb/utilities/table_properties_collectors.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "rocksdb/version.h"
#include "rocksdb/wal_iterator.h"
#include "rocksdb/wide_columns.h"

namespace ROCKSDB_NAMESPACE {

struct ColumnFamilyOptions;
struct CompactionOptions;
struct CompactRangeOptions;
struct DBOptions;
struct ExternalSstFileInfo;
struct FlushOptions;
struct FlushWALOptions;
struct IOStatsContext;
struct Options;
struct PerfContext;
struct ReadOptions;
struct TableProperties;
struct WriteOptions;
struct WaitForCompactOptions;
class Env;
class CoroDB;
class EventListener;
class FileSystem;
class LazyWideColumns;
class LazyWideColumnsBatch;
class MultiScan;
class Replayer;
class StatsHistoryIterator;
class TraceReader;
class TraceWriter;
class WriteBatch;

extern const std::string kDefaultColumnFamilyName;
extern const std::string kPersistentStatsColumnFamilyName;
struct ColumnFamilyDescriptor {
  std::string name;
  ColumnFamilyOptions options;
  ColumnFamilyDescriptor()
      : name(kDefaultColumnFamilyName), options(ColumnFamilyOptions()) {}
  ColumnFamilyDescriptor(const std::string& _name,
                         const ColumnFamilyOptions& _options)
      : name(_name), options(_options) {}
};

struct OutputMetadata {
  // For each field, std::nullopt means the metadata was not requested.

  // If engaged, receives the key timestamp.
  std::optional<std::string> timestamp;

  OutputMetadata& WantTimestamp(bool want = true) {
    if (want) {
      timestamp.emplace();
    } else {
      timestamp.reset();
    }
    return *this;
  }

  // If engaged, set to true when an explicit-snapshot read observes a later
  // write for the same key than the snapshot can return. May be true when the
  // read returns NotFound because the key was created after the snapshot.
  //
  // A "later write" is any committed (visible) point operation of type Put,
  // Delete, Merge, SingleDelete, BlobIndex, DeletionWithTimestamp,
  // WideColumnEntity, or ValuePreferredSeqno, as well as a covering range
  // tombstone (DeleteRange) with sequence number greater than the snapshot.
  // For ordinary DB reads, a committed write that completes before this read
  // begins is guaranteed to be reported. A write that races with this read may
  // or may not be reported. A true result always identifies a committed write
  // in the sequence-number interval after the snapshot and through the read's
  // sampled upper bound.
  //
  // Caveats:
  //   * Transaction reads that require a custom visibility callback are not
  //     supported.
  //   * `ReadOptions::ignore_range_deletions` does not affect metadata
  //     tracking: newer covering range tombstones are still reported.
  //   * Has no effect when `read_options.snapshot` is null; the field is
  //     always left as false in that case.
  std::optional<bool> newer_version_present;

  OutputMetadata& WantNewerVersionPresent(bool want = true) {
    if (want) {
      newer_version_present.emplace(false);
    } else {
      newer_version_present.reset();
    }
    return *this;
  }
};

struct MultiGetOutputMetadata {
  // For each field, std::nullopt means the metadata was not requested.

  // If engaged, resized to num_keys and filled with key timestamps.
  std::optional<std::vector<std::string>> timestamps;

  MultiGetOutputMetadata& WantTimestamps(bool want = true) {
    if (want) {
      timestamps.emplace();
    } else {
      timestamps.reset();
    }
    return *this;
  }

  // If engaged, resized to num_keys and filled with newer-version metadata.
  // See OutputMetadata::newer_version_present.
  // Each entry is 0 for false and 1 for true.
  std::optional<std::vector<uint8_t>> newer_version_present;

  MultiGetOutputMetadata& WantNewerVersionPresent(bool want = true) {
    if (want) {
      newer_version_present.emplace();
    } else {
      newer_version_present.reset();
    }
    return *this;
  }
};

class ColumnFamilyHandle {
 public:
  virtual ~ColumnFamilyHandle() = default;
  // Returns the name of the column family associated with the current handle.
  virtual const std::string& GetName() const = 0;
  // Returns the ID of the column family associated with the current handle.
  virtual uint32_t GetID() const = 0;
  // Fills "*desc" with the up-to-date descriptor of the column family
  // associated with this handle. Since it fills "*desc" with the up-to-date
  // information, this call might internally lock and release DB mutex to
  // access the up-to-date CF options.  In addition, all the pointer-typed
  // options cannot be referenced any longer than the original options exist.
  //
  // Note that this function is not supported in RocksDBLite.
  virtual Status GetDescriptor(ColumnFamilyDescriptor* desc) = 0;
  // Returns the comparator of the column family associated with the
  // current handle.
  virtual const Comparator* GetComparator() const = 0;
};

// Opaque handle to a prepared-but-not-committed external file ingestion,
// produced by DB::PrepareFileIngestion(). Pass it to
// DB::CommitFileIngestionHandle(s)() to make the prepared files visible, or
// call Abort() (or simply destroy the handle) to roll the ingestion back: that
// deletes the staged files and releases the reserved internal file numbers.
//
// A handle MUST NOT outlive the DB that produced it.
class FileIngestionHandle {
 public:
  virtual ~FileIngestionHandle() = default;

  // Cancel this prepared ingestion: delete the staged files and release the
  // reserved file numbers, leaving the DB unchanged. The handle is spent
  // afterwards. Equivalent to simply destroying the handle, but explicit and
  // returns a Status.
  virtual Status Abort() = 0;

  // Metadata of the ingested files this handle will make visible on commit.
  // The files exist from prepare until commit or abort and keep their path,
  // number, size and checksum when committed, so a caller can read them
  // before they go live. Empty once the handle is spent.
  //
  // Set fields:
  //   directory
  //   relative_filename
  //   name
  //   db_path
  //   file_number
  //   size
  //   temperature
  //   file_checksum
  //   file_checksum_func_name
  //   smallestkey
  //   largestkey
  //   num_entries
  //   num_deletions
  //   smallest_seqno, largest_seqno: only with allow_db_generated_files;
  //     otherwise commit assigns them
  //
  // Left at defaults (commit decides them):
  //   epoch_number
  //   file_creation_time
  //   oldest_ancestor_time
  //
  // Does not include the range-tombstone file that an atomic_replace_range
  // ingestion may add at commit.
  virtual std::vector<SstFileMetaData> GetPreparedFiles() const = 0;

  FileIngestionHandle(const FileIngestionHandle&) = delete;
  FileIngestionHandle& operator=(const FileIngestionHandle&) = delete;
  FileIngestionHandle(FileIngestionHandle&&) = delete;
  FileIngestionHandle& operator=(FileIngestionHandle&&) = delete;

 protected:
  FileIngestionHandle() = default;
};

static const int kMajorVersion = ROCKSDB_MAJOR;
static const int kMinorVersion = ROCKSDB_MINOR;

struct GetMergeOperandsOptions {
  using ContinueCallback = std::function<bool(Slice)>;

  // A limit on the number of merge operands returned by the GetMergeOperands()
  // API. In contrast with ReadOptions::merge_operator_max_count, this is a hard
  // limit: when it is exceeded, no merge operands will be returned and the
  // query will fail with an Incomplete status. See also the
  // DB::GetMergeOperands() API below.
  int expected_max_number_of_operands = 0;

  // `continue_cb` will be called after reading each merge operand, excluding
  // any base value. Operands are read in order from newest to oldest. The
  // operand value is provided as an argument.
  //
  // Returning false will end the lookup process at the merge operand on which
  // `continue_cb` was just invoked. Returning true allows the lookup to
  // continue.
  //
  // If it is nullptr, `GetMergeOperands()` will behave as if it always returned
  // true (continue fetching merge operands until there are no more).
  ContinueCallback continue_cb;
};

// A collections of table properties objects, where
//  key: is the table's file name.
//  value: the table properties object of the given table.
using TablePropertiesCollection =
    std::unordered_map<std::string, std::shared_ptr<const TableProperties>>;

// Serializes opaque metadata returned through PreparedFileInfo.
Status SerializePreparedFileInfo(const PreparedFileInfo& prepared_file_info,
                                 std::string* output);

// Restores opaque metadata serialized by SerializePreparedFileInfo().
Status DeserializePreparedFileInfo(
    const Slice& input,
    std::shared_ptr<const PreparedFileInfo>* prepared_file_info);

// A DB is a persistent, versioned ordered map from keys to values.
// A DB is safe for concurrent access from multiple threads without
// any external synchronization.
// DB is an abstract base class with one primary implementation (DBImpl)
// and a number of wrapper implementations.
class DB {
 public:
  // Open the database with the specified "name" for reads and writes.
  // On success, stores the database in *dbptr and returns OK.
  // On error, resets *dbptr and returns a non-OK status, including
  // if the DB is already open (read-write) by another DB object. (This
  // guarantee depends on options.env->LockFile(), which might not provide
  // this guarantee in a custom Env implementation.)
  static Status Open(const Options& options, const std::string& name,
                     std::unique_ptr<DB>* dbptr);

  // Open DB with column families.
  // db_options specify database specific options
  // column_families is the vector of all column families in the database,
  // containing column family name and options. You need to open ALL column
  // families in the database. To get the list of column families, you can use
  // ListColumnFamilies().
  //
  // The default column family name is 'default' and it's stored
  // in ROCKSDB_NAMESPACE::kDefaultColumnFamilyName.
  // If everything is OK, handles will on return be the same size
  // as column_families --- handles[i] will be a handle that you
  // will use to operate on column family column_family[i].
  // Before destroying the DB, you have to close all column families by calling
  // DestroyColumnFamilyHandle() with all the handles.
  static Status Open(const DBOptions& db_options, const std::string& name,
                     const std::vector<ColumnFamilyDescriptor>& column_families,
                     std::vector<ColumnFamilyHandle*>* handles,
                     std::unique_ptr<DB>* dbptr);

  // OpenForReadOnly() creates a Read-only instance that supports reads alone.
  //
  // All DB interfaces that modify data, like put/delete, will return error.
  // Automatic Flush and Compactions are disabled and any manual calls
  // to Flush/Compaction will return error.
  //
  // While a given DB can be simultaneously opened via OpenForReadOnly
  // by any number of readers, if a DB is simultaneously opened by Open
  // and OpenForReadOnly, the read-only instance has undefined behavior
  // (though can often succeed if quickly closed) and the read-write
  // instance is unaffected. See also OpenAsSecondary.

  // Open the database for read only.
  //
  // If error_if_wal_file_exists is true, returns an error when a non-empty
  // WAL file exists. Empty WAL files can be left behind by features such as
  // async WAL precreation and are tolerated.
  //
  static Status OpenForReadOnly(const Options& options, const std::string& name,
                                std::unique_ptr<DB>* dbptr,
                                bool error_if_wal_file_exists = false);

  // Open the database for read only with column families.
  //
  // When opening DB with read only, you can specify only a subset of column
  // families in the database that should be opened. However, you always need
  // to specify default column family. The default column family name is
  // 'default' and it's stored in ROCKSDB_NAMESPACE::kDefaultColumnFamilyName
  //
  // If error_if_wal_file_exists is true, returns an error when a non-empty
  // WAL file exists. Empty WAL files can be left behind by features such as
  // async WAL precreation and are tolerated.
  //
  static Status OpenForReadOnly(
      const DBOptions& db_options, const std::string& name,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr,
      bool error_if_wal_file_exists = false);

  // OpenAsSecondary() creates a secondary instance that supports read-only
  // operations and supports dynamic catch up with the primary (through a
  // call to TryCatchUpWithPrimary()).
  //
  // All DB interfaces that modify data, like put/delete, will return error.
  // Automatic Flush and Compactions are disabled and any manual calls
  // to Flush/Compaction will return error.
  //
  // Multiple secondary instances can co-exist at the same time.
  //
  // The primary can delete obsolete files that a secondary still references.
  // To keep those files safely accessible, applications must either coordinate
  // primary deletion with all secondaries, or provide an Env/FileSystem that
  // delays physical deletion until every instance releases the file. As a
  // table-files-only workaround when `open_files_async=false`, setting
  // `max_open_files=-1` makes the secondary eagerly open its current SSTs;
  // this does not protect other file types.
  //
  // With `open_files_async=true`, OpenAsSecondary returns before its current
  // SSTs have all been opened, so `max_open_files=-1` does not provide that
  // workaround. A missing file can surface as a background error and/or a read
  // error. TryCatchUpWithPrimary can resolve a transient, non-latched error if
  // a newer primary version no longer references the file. A latched
  // asynchronous-open background error requires closing and reopening the
  // secondary after fixing the underlying problem.
  //

  // Open DB as secondary instance
  //
  // The options argument specifies the options to open the secondary instance.
  // Options.max_open_files should be set to -1.
  // The name argument specifies the name of the primary db that you have used
  // to open the primary instance.
  // The secondary_path argument points to a directory where the secondary
  // instance stores its info log.
  // The dbptr is an out-arg corresponding to the opened secondary instance.
  //
  // Return OK on success, non-OK on failures.
  //
  // WARNING: Secondary databases cannot read shared SST files that have been
  // truncated in the primary database. To avoid compatibility issues, users
  // should refrain from using features in the primary database that can cause
  // truncation, such as setting `rate_bytes_per_sec > 0` and
  // `bytes_max_delete_chunk > 0` when invoking RocksDB's implementation of
  // `NewSstFileManager()`.
  static Status OpenAsSecondary(const Options& options, const std::string& name,
                                const std::string& secondary_path,
                                std::unique_ptr<DB>* dbptr);

  // Open DB as secondary instance with specified column families
  //
  // When opening DB in secondary mode, you can specify only a subset of column
  // families in the database that should be opened. However, you always need
  // to specify default column family. The default column family name is
  // 'default' and it's stored in ROCKSDB_NAMESPACE::kDefaultColumnFamilyName
  //
  // Column families created by the primary after the secondary instance starts
  // are currently ignored by the secondary instance.  Column families opened
  // by secondary and dropped by the primary will be dropped by secondary as
  // well (on next invocation of TryCatchUpWithPrimary()). However the user
  // of the secondary instance can still access the data of such dropped column
  // family as long as they do not destroy the corresponding column family
  // handle.
  //
  // The options argument specifies the options to open the secondary instance.
  // Options.max_open_files should be set to -1.
  // The name argument specifies the name of the primary db that you have used
  // to open the primary instance.
  // The secondary_path argument points to a directory where the secondary
  // instance stores its info log.
  // The column_families argument specifies a list of column families to open.
  // If default column family is not specified or if any specified column
  // families does not exist, the function returns non-OK status.
  // The handles is an out-arg corresponding to the opened database column
  // family handles.
  // The dbptr is an out-arg corresponding to the opened secondary instance.
  // Before destroying the DB, the user should call
  // DestroyColumnFamilyHandle() on all the handles.
  //
  // Return OK on success, non-OK on failures.
  static Status OpenAsSecondary(
      const DBOptions& db_options, const std::string& name,
      const std::string& secondary_path,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr);

  // EXPERIMENTAL

  // Open a database as a follower. The difference between this and opening
  // as secondary is that the follower database has its own directory with
  // links to the actual files, and can tolarate obsolete file deletions by
  // the leader to its own database. Another difference is the follower
  // tries to keep up with the leader by periodically tailing the leader's
  // MANIFEST, and (in the future) memtable updates, rather than relying on
  // the user to manually call TryCatchupWithPrimary().
  // If the leader's MANIFEST belongs to another DB (another DB ID), for example
  // after the leader DB is destroyed and created again at the same path, the
  // follower stops catching up and keeps serving its current data. Reopen the
  // follower to read the new DB.

  // Open as a follower with the default column family
  static Status OpenAsFollower(const Options& options, const std::string& name,
                               const std::string& leader_path,
                               std::unique_ptr<DB>* dbptr);

  // Open as a follower with multiple column families
  static Status OpenAsFollower(
      const DBOptions& db_options, const std::string& name,
      const std::string& leader_path,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr);

  // EXPERIMENTAL: opens a tail reader of the fence-mode writer DB at
  // `writer_path` (see DBOptions::fence_mode and FenceToken). A tail reader is
  // a follower (see OpenAsFollower()) that the application also writes to: it
  // applies the same input stream as the writer, but keeps it only in
  // memtables, and serves reads from its memtables together with the writer's
  // SST files. `name` is the reader's own directory.
  //
  // Open. The open takes the writer's state at its newest fence token, and
  // GetLatestFence() returns that token. The application resumes the stream at
  // that fence, and calls SealAtFence() at each fence as on the writer. As in a
  // follower open, the open deletes leftover *.trash files in the reader's
  // cf_paths and wal_dir.
  //
  // Catch-up. A background catch-up takes newer writer state. When the writer
  // has published the token of a fence that the reader has also sealed, the
  // catch-up installs the writer's files for that fence and drops the reader's
  // memtables for it in one step. When the writer is ahead, the reader holds
  // the writer's newer state until it has sealed the same fence itself. Reads
  // see one point of the stream across column families, except for the effect
  // of a writer compaction filter: records that the filter drops on the writer
  // disappear from the reader when the reader installs the compacted files. A
  // writer compaction installs in each column family on its own, so a read of
  // several column families can see the filter applied in one column family and
  // not yet in another. To recover, or when the reader falls too far behind,
  // close the reader and open it again. The open drops all reader memtables,
  // installs the writer's state at its newest token, and GetLatestFence()
  // returns that token.
  //
  // Requirements:
  // - `column_families` must be exactly the column families of the writer
  //   (InvalidArgument otherwise). If the writer's set changes during the open,
  //   the open returns TryAgain or InvalidArgument, and a retry returns
  //   InvalidArgument while `column_families` does not match.
  // - The writer must have published its first fence token: until then the open
  //   returns TryAgain. The open ends at the newest token and holds the later
  //   writer flushes, so it does not wait for them; the catch-up applies them
  //   at the next token. It can also return TryAgain when a file of that state
  //   is gone, for example when the writer compacted it away after a writer
  //   flush without a token that the open holds, and when the writer's state
  //   holds data after its newest token that it can read only from the full
  //   state that starts the writer's newest MANIFEST (see
  //   DBOptions::fence_mode); retry it. It can also return TryAgain when the
  //   writer starts a new MANIFEST during the open. After a writer reopen that
  //   starts a new MANIFEST, or after the writer starts a new MANIFEST, the
  //   open succeeds only after the writer writes its next token.
  // - Bound the retries: a writer that never runs in fence mode, or a writer
  //   file that is lost or corrupt, keeps returning TryAgain.
  // - The writer's sequence numbers must be below DBOptions::reader_seqno_base
  //   (InvalidArgument otherwise).
  //
  // Writes and seals. A reader write never goes to a WAL or an SST file. Reader
  // writes get sequence numbers from DBOptions::reader_seqno_base on. Writes
  // ignore WriteOptions::disableWAL, sync and low_pri, and
  // rate_limiter_priority = Env::IO_USER: there is no WAL, that priority limits
  // only WAL writes, and the reader runs no compaction to give way to. As on
  // every DB, a rate_limiter_priority other than Env::IO_TOTAL and Env::IO_USER
  // fails with InvalidArgument. A full memtable, and SealAtFence(), make the
  // mutable memtable immutable without a flush. On close, the reader's
  // memtables are dropped, and the next open starts again from the writer's
  // newest token.
  //
  // Write stops. At each seal (a full memtable or SealAtFence()) and at the end
  // of each catch-up pass, the reader checks two limits. Writes stop when the
  // memtables of all column families use tail_reader_memtable_budget_bytes or
  // more, or when a column family has exactly
  // tail_reader_max_immutable_memtables immutable memtables. A stopped write
  // waits like a normal write stop: "rocksdb.is-write-stopped" is 1, and a
  // no_slowdown write gets Incomplete. A catch-up pass ends the stop once the
  // memtables are below both limits (a bulk seal also stops writes until its
  // install, see "Bulk load" below). A dropped memtable counts until no read,
  // iterator or snapshot uses it (see "Snapshots" below), so the stop can end
  // only at a pass after the last use ends. When no SealAtFence() runs (a seal
  // waits behind a stopped write), that pass is the next periodic pass, up to
  // follower_refresh_catchup_period_ms later. A snapshot keeps its memtables in
  // memory until it is released, so the stop may not end while the snapshot
  // lives. So a thread that holds a snapshot of this reader must not make a
  // reader write that can wait for the stop. To close the reader while a write
  // waits:
  // 1. Call CancelAllBackgroundWork(db, /*wait=*/false) from
  //    rocksdb/convenience.h. A blocked write then returns ShutdownInProgress.
  // 2. Wait until the other threads that use the reader return. Do not call
  //    Close() while other threads still use the reader.
  // 3. Call Close().
  //
  // These limits never stop SealAtFence() itself, and it never waits for a
  // flush, but it waits in the write queue behind a write that the stop holds.
  // Reader writes never stall on a write buffer manager. Reader memtables stay
  // in the write buffer manager until they are freed, so do not share a write
  // buffer manager between a tail reader and other DBs: the other DBs flush
  // early, and with allow_stall their writes can stall.
  //
  // Waits for a catch-up pass. SealAtFence() waits in the write queue like a
  // write, so it waits behind a write that is stopped, and it waits while a
  // catch-up pass holds the DB mutex; that hold includes MANIFEST and table
  // file I/O. A write that seals a full memtable and GetLatestFence() also wait
  // for a running pass. Data reads (Get(), GetEntity(), MultiGet(),
  // MultiGetEntity(), GetMergeOperands(), iterators, NewIterators(),
  // GetSnapshot() and ReleaseSnapshot()) never wait for a pass: a seal or an
  // install makes its new state visible to reads in one short step that does no
  // I/O, and a read waits at most for that step. Property calls (also
  // "rocksdb.is-write-stopped"), metadata calls and GetLatestFence() take the
  // DB mutex, so they wait for a running pass. A pass runs at each
  // SealAtFence(), at each follower_refresh_catchup_period_ms, and up to
  // follower_catchup_retry_count times while passes fail.
  //
  // Sizing guidance (RocksDB does not check it; outside it, writes can stop for
  // good, and the application fixes the configuration and reopens the reader):
  // tail_reader_memtable_budget_bytes must hold the records between two fences,
  // plus the records that the reader applies in one catch-up period
  // (follower_refresh_catchup_period_ms), plus one write_buffer_size per column
  // family, plus the memory that long-lived snapshots and iterators pin. The
  // reader frees memory only at the tokens that the writer publishes. Writer
  // flushes without a token (DBOptions::fence_mode) free writer memory, not
  // reader memory: the reader holds them until the next token.
  // tail_reader_max_immutable_memtables needs the same margin for the records.
  // It does not count the memtables that only snapshots and iterators pin;
  // only the budget counts them.
  //
  // Holds. In these cases the catch-up stops at its last installed state and
  // keeps serving it until the application closes and opens the reader again,
  // or, where noted, a lost tail ends the hold:
  // - The writer adds or drops a column family. The catch-up logs the reason.
  // - The application skipped a seal that the writer made. Once the reader
  //   seals a later fence, the catch-up holds with Corruption at that writer
  //   token. A lost tail (see "New writer MANIFEST") also ends this hold. A
  //   skipped seal in a lost tail is not reported.
  // - Applying a MANIFEST record fails, or a table file fails to open with an
  //   error other than a missing or corrupt file (for example, an I/O error).
  //   As on a plain follower, these errors stop the catch-up.
  // - The catch-up holds on a missing file while writes are stopped. The reader
  //   cannot reach the fence that would heal the hold.
  // While it holds, the reader keeps the writer's MANIFEST records that it
  // reads in memory, up to the end of the current writer MANIFEST. A lost tail
  // also drops them. tail_reader_memtable_budget_bytes does not count them.
  // GetLatestFence() stops moving, and writes stop once memory fills (at once
  // while a bulk seal waits for its install). The application has no status
  // that says a reopen is needed: an application that sees GetLatestFence()
  // stay behind the writer's newest token for longer than it expects, or sees
  // "rocksdb.is-write-stopped" stay 1, reopens the reader.
  //
  // Bulk load: the writer ingests files at fence F_b, right after a seal at
  // fence F_a (the fences A and B of IngestExternalFileOptions::fence_token).
  // The reader seals F_a, then F_b with SealAtFenceOptions::wait_for_install,
  // at the same point of the stream; a reader that opened at F_a seals only
  // F_b. Writes then stop until the catch-up installs F_b (the bulk write
  // stop), so a read never sees a record after the bulk load without the bulk
  // data. The writer's ingestion of F_b must not wait for reader writes after
  // F_b.
  // - Sealed without wait_for_install: the catch-up holds at F_b. Writes do not
  //   stop then, so reads show records after the bulk load without the bulk
  //   data (for example, a merge applies to the value before the bulk load),
  //   and GetLatestFence() stops moving, until the reader is reopened or a lost
  //   tail drops the held unit (see "New writer MANIFEST" below).
  // - Install cost: the catch-up pass that installs F_b checks and opens every
  //   bulk file one at a time while it holds the DB mutex (the reader links
  //   each file when it reads the record, see the limits below).
  // - How long writes stop: with one bulk load, the bulk write stop ends at the
  //   first catch-up pass that installs F_b. When the application feeds both
  //   DBs at about the same stream position, the reader usually bulk seals F_b
  //   before the writer publishes it, because the writer's ingestion first
  //   flushes through F_a. The bulk seal wakes one catch-up pass, which usually
  //   does not find F_b yet. The next pass runs
  //   follower_refresh_catchup_period_ms later, so the stop usually lasts about
  //   that long from the bulk seal. If the writer publishes F_b later than
  //   that, the stop lasts until the first periodic pass after the publish. A
  //   smaller value shortens the stop.
  // - Missing bulk file: the reader links each bulk file only when a catch-up
  //   pass first reads the bulk load. Before that pass, the writer can seal a
  //   later fence, then compact a bulk file away and delete it. The catch-up
  //   then needs that compaction, at the later fence, to heal the missing
  //   file. It reaches the compaction only after the reader seals the later
  //   fence, and the application cannot reach that seal while the bulk seal
  //   stops reader writes. So the stop lasts until the reader is reopened (see
  //   the missing-file case above). A smaller
  //   follower_refresh_catchup_period_ms makes this window shorter. In general,
  //   if the catch-up holds for a reason that needs a reopen (this case, or a
  //   reason listed under Holds), the stop lasts until the reopen.
  // - Two bulk loads in a row: when the writer bulk loads F_b, then F_c, the
  //   reader bulk seals F_b, then F_c, with no plain seal in between. Writes
  //   then stay stopped until the catch-up installs F_c, also when an earlier
  //   pass installs F_b.
  // - Writer never publishes F_b (for example, its ingestion failed for good):
  //   call CancelAllBackgroundWork(db, /*wait=*/false), wait until the
  //   application's threads that use the reader return (a stopped write returns
  //   ShutdownInProgress), then call Close() and open the reader again. After
  //   the reopen, the application resumes at GetLatestFence(). If that is F_a,
  //   a bulk seal of F_b stops writes again until the catch-up installs F_b, so
  //   the application bulk seals F_b again only if the writer still publishes
  //   F_b (for example, it retries the ingestion).
  // - Writer restart with data after its newest token T (for example, data that
  //   the writer's shutdown flush persisted): the writer's open is not a fence
  //   step (see IngestExternalFileOptions::fence_token), so the writer refuses
  //   a bulk load at T+1. The reader refuses the bulk seal of T+1 when it wrote
  //   that data, by the same rule (nothing written since the newest fence
  //   step). The application seals T+1 on both DBs and bulk loads at T+2, so
  //   both keep the same ordinals.
  // - Writer open that is not a fence step because its MANIFEST does not show
  //   where T ends (see IngestExternalFileOptions::fence_token): the writer
  //   refuses a bulk load at T+1. A reader that has not been reopened since the
  //   writer restart, and wrote no record since its newest fence step, accepts
  //   the bulk seal of T+1. When the application then seals T+1 on the reader
  //   as in the case above, that seal returns InvalidArgument, because the
  //   reader already sealed T+1. The reader's writes stop until the catch-up
  //   installs the writer's T+1. To avoid this case, seal both DBs after every
  //   writer open, as the fence_token comment advises.
  // - Seals of one reader must not run at the same time.
  //
  // New writer MANIFEST: the writer starts a new MANIFEST, for example at a
  // writer open, or when the MANIFEST reaches its size limit (see
  // max_manifest_file_size). The new MANIFEST starts with the full state: the
  // writer's complete state at its newest fence, plus any later data that
  // flushes without a token persisted. The writer deletes the old MANIFEST
  // soon after, unless its file deletions are disabled. The reader follows the
  // writer to the new MANIFEST without a reopen; in the usual case the
  // application needs to do nothing other than follow the sizing guidance
  // below. A switch happens at the start of a catch-up pass, in one of two
  // cases: a normal switch or a lost tail.
  // - Normal switch: the reader has read the old MANIFEST to its end. It
  //   installs every held fence of the old MANIFEST, drops what it still holds
  //   without a newer token (writer flushes after the newest token, and a full
  //   state that waits), and then switches. If a held fence of the old
  //   MANIFEST never installs (for example, the reader never seals it), the
  //   reader stays on the old MANIFEST until a lost tail happens.
  // - Lost tail: a read of the old MANIFEST failed, CURRENT names the new one,
  //   and the reopen of the old MANIFEST returns NotFound or PathNotFound (for
  //   example, the writer deleted the old file). Any other reopen error keeps
  //   what the reader holds, and a later pass tries again. On a lost tail, the
  //   reader cannot read the rest of the old MANIFEST. It drops every writer
  //   change from the old MANIFEST that it still holds, and switches. A
  //   dropped change also ends its hold (for example, a bulk fence that the
  //   reader sealed without wait_for_install).
  // - Full state: the reader applies the full state at once only when it
  //   restates the reader's state: the same newest token, no writer data after
  //   it, and only files that the reader has installed. Otherwise the reader
  //   holds the full state, like a writer flush without a token, until the
  //   first fence that the writer publishes after the switch, and installs at
  //   that fence once the reader has sealed it. This is the usual case after a
  //   writer restart that wrote after its last seal (its shutdown flush
  //   persists data after the newest token), and also after a second new writer
  //   MANIFEST (a restart or a roll) before a new fence. If the writer
  //   publishes no new fence (for example, it stays idle after a restart), the
  //   catch-up keeps holding, and a reopen also waits for that fence.
  // - Cost: a switch checks every writer file under the DB mutex, as a
  //   follower switch does.
  // - Memory: after a switch with a held full state, the reader frees
  //   memtables again only at the first fence that the writer publishes after
  //   the switch, and keeps every memtable from its installed fence through
  //   that fence. If the writer starts a new MANIFEST more than once while the
  //   reader is behind, the reader can also miss the tokens of a MANIFEST that
  //   it never opened. It then frees memtables only at the first fence after
  //   the full state of the newest MANIFEST. The held records stay in memory,
  //   and tail_reader_memtable_budget_bytes does not count them. As an
  //   estimate, a held full state uses about 464 bytes per writer file (the
  //   sizeof of one decoded file record on x86-64, which can change between
  //   releases), plus the file's smallest and largest keys when they do not
  //   fit in the string's inline buffer: about 46 MB plus the keys for 100,000
  //   files. The pass that applies it needs about twice that for a short time.
  // - Write stops: writes stop until the reader is reopened in two cases. The
  //   memtables do not fit in tail_reader_memtable_budget_bytes or
  //   tail_reader_max_immutable_memtables, or the reader seals a bulk-load
  //   fence at or below the full state's fence with wait_for_install and the
  //   stream has records after that fence.
  // - Restored or repaired writer: after the writer is restored from a backup
  //   or an older copy, or repaired, close the reader, delete the reader
  //   directory and open it again (see Known limits). A running reader does
  //   not always detect such a writer. A full state with a token below the
  //   token that the reader applied returns Corruption, and a full state
  //   without a token holds the catch-up, but each lasts only until the writer
  //   starts another MANIFEST, which drops the held full state. In other
  //   cases, and after such a switch, the reader can follow the restored
  //   writer, whose new files can reuse the numbers of files that the reader
  //   still uses, so the reader can hold with an error or return data of the
  //   old files. DB::OpenAsTailReader() returns TryAgain until the writer,
  //   opened with fence_mode, publishes its first token.
  // - Sizing guidance: use a large max_manifest_file_size on the writer, avoid
  //   writer restarts while the writer is ahead of the reader, and size the
  //   reader budget for the writer's lead at a restart plus one writer fence
  //   interval.
  //
  // Snapshots: GetSnapshot() pins, in one step, the current state of every
  // column family (the writer files and the reader memtables) and the reader
  // sequence number. As on other DBs, it returns nullptr when the memtable of
  // a column family does not support snapshots (a custom MemTableRep).
  // - Reads at a snapshot: when ReadOptions::snapshot names it, these calls
  //   read that state, also after a catch-up that drops the memtables or a
  //   writer compaction that removes the files: Get(), GetAsync(),
  //   GetEntity() (also with attribute groups), GetEntityLazy(),
  //   GetMergeOperands(), KeyMayExist(), MultiGet() (all forms),
  //   MultiGetAsync(), MultiGetEntity() (all forms), MultiGetEntityLazy(),
  //   NewIterator(), NewIterators(), and the iterators built on them
  //   (NewMultiScan(), NewCoalescingIterator(), NewAttributeGroupIterator()).
  //   The *WithMetadata() forms of these calls also read that state when they
  //   do not ask for newer_version_present. An iterator from NewIterator(),
  //   NewIterators(), NewCoalescingIterator() or NewAttributeGroupIterator()
  //   that was created with a snapshot keeps its view after
  //   ReleaseSnapshot(). NewMultiScan() can create a new iterator from its
  //   ReadOptions while it runs, so keep the snapshot until the MultiScan is
  //   destroyed.
  // - Not supported: these return NotSupported with a snapshot:
  //   Iterator::Refresh(snapshot), Refresh() of an iterator created with a
  //   snapshot (auto_refresh_iterator_with_snapshot has no effect), and, as
  //   on other secondary DBs, the *WithMetadata() calls that ask for
  //   newer_version_present. A snapshot that this reader did not create also
  //   returns NotSupported (in the status of each key or group for batched
  //   and attribute group calls; KeyMayExist() returns false).
  //   GetApproximateSizes() and the properties take no snapshot, and the
  //   snapshot properties (rocksdb.num-snapshots,
  //   rocksdb.oldest-snapshot-time and rocksdb.oldest-snapshot-sequence) do
  //   not count reader snapshots. GetUnixTime() and GetTimestamp() of a
  //   reader snapshot return 0.
  // - Lifetime:
  //   - What stays pinned: until ReleaseSnapshot(), and until the iterators
  //     and the pinning results created with the snapshot are destroyed, the
  //     pinned memtables stay in memory and count toward
  //     tail_reader_memtable_budget_bytes, and the links to the pinned files
  //     stay. The pinning results are GetEntityLazy() and
  //     MultiGetEntityLazy() results, and large GetMergeOperands() results.
  //   - When it is freed: after that, a background thread frees the pinned
  //     memtables, and the next catch-up pass deletes the links of files
  //     that no Version uses.
  //   - Keep the snapshot alive while a read uses it: a ReleaseSnapshot()
  //     that races with a read at the same snapshot is a misuse, because it
  //     frees the SuperVersion that the read uses. GetAsync() and
  //     MultiGetAsync() can read the snapshot after they return, so keep the
  //     snapshot until the callback runs.
  //   - Close(): it returns Aborted while a snapshot is unreleased, as on
  //     other DBs. Release the snapshots and call Close() again. The
  //     destructor releases the snapshots that are left.
  //
  // Not supported:
  // - Options (InvalidArgument or NotSupported): fence_mode, unordered_write,
  //   two_write_queues, enable_pipelined_write, manual_wal_flush,
  //   enable_blob_direct_write, user-defined timestamps, inplace_update_support
  //   and max_successive_merges > 0.
  // - Calls (NotSupported): IngestExternalFile(s), IngestWriteBatchWithIndex(),
  //   Flush(), WaitForCompact() with a flush and TryCatchUpWithPrimary().
  // - Checkpoints and backups (Checkpoint, BackupEngine, GetLiveFiles(),
  //   GetLiveFilesStorageInfo(), GetLiveFilesChecksumInfo()) return
  //   NotSupported: the reader's own data is only in memtables, so take
  //   checkpoints and backups on the writer.
  //
  // Known limits:
  // - The reader hard-links the writer SST files of each catch-up record when
  //   it reads the record, also while it holds it (except after a hold with an
  //   error). It deletes a link once no installed Version, no read and no held
  //   record uses the file, so a writer compaction frees disk space only after
  //   the reader installs it. Links left from an earlier session or from a
  //   failed open are deleted by the first full-scan purge, which runs
  //   delete_obsolete_files_period_micros after the open. To free that space at
  //   once, delete the reader directory before the next open. Also delete the
  //   reader directory before the next open if the writer DB at `writer_path`
  //   was created again or restored: old links can have the same names as the
  //   new writer files.
  // - The reader links the writer's table files from `writer_path` into its own
  //   directory. Open the reader with the default db_paths and cf_paths, not
  //   the writer's: a table file outside the reader directory is opened in
  //   place without a link, and after the writer deletes it, a Get of a key in
  //   it can return NotFound when the file must be opened again (a limited
  //   max_open_files). A writer that keeps table files in other db_paths or
  //   cf_paths cannot be followed: the open keeps returning TryAgain.
  // - Do not share wal_dir with the writer. The reader purges obsolete files in
  //   its own wal_dir, as a base follower does, so it can delete the writer's
  //   archived WAL files there.
  // - With verify_sst_unique_id_in_manifest = false, the open checks only the
  //   size of each writer table file. A file with the right size that fails to
  //   open is not reported, and the open can keep an older state of that column
  //   family. Keep the default (true).
  // - Each successful SealAtFence() call keeps a fence group of about 64 bytes
  //   plus 16 bytes per column family plus the token payload until the
  //   catch-up installs the writer state of that fence; the budget does not
  //   count it. During a hold, the number of these groups has no bound: each
  //   successful seal adds one. The groups stay until the catch-up installs
  //   again, or, for a hold that only a reopen ends, until the reader is
  //   reopened.
  // - ReadOptions::read_tier = kPersistedTier in Get() and MultiGet() still
  //   reads the reader's memtables, which are never persisted.
  // - GetLatestFence() returns the token of the installed writer state, which
  //   the catch-up moves forward; reader seals do not change it. Resume the
  //   stream from it only right after an open.
  // - The writer's reader_seqno_base guard does not check ingested files (see
  //   DBOptions::reader_seqno_base).
  // - A bulk load in the stream (IngestExternalFileOptions::fence_token)
  //   needs a bulk seal; see "Bulk load" above.
  // - Reader seals send no EventListener::OnMemTableSealed() event. The seal of
  //   a secondary's catch-up sends none either.
  static Status OpenAsTailReader(
      const DBOptions& db_options, const std::string& name,
      const std::string& writer_path,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr);
  // End EXPERIMENTAL

  static Status OpenAndCompact(
      const std::string& name, const std::string& output_directory,
      const std::string& input, std::string* output,
      const CompactionServiceOptionsOverride& override_options);

  // Opens a database and runs compaction without modifying the original DB.
  //
  // This read-only operation outputs compaction results to a directory under
  // the source database instead of installing them. When
  // `DBOptions::use_session_tmp_dir_for_remote_compaction` is true,
  // `output_directory` must be a single directory name and the path is
  // `<name>/session_tmp/<output_directory>`. Otherwise, the path is
  // `<name>/<output_directory>`. For compatibility, an already DB-rooted
  // `output_directory` is also accepted when the option is false.
  // Designed primarily for use with `CompactionService` to process remote
  // compaction jobs.
  //
  // Parameters:
  // - `options`: Additional controls
  //   * `max_secondary_open_retries` bounds retries for transient failures
  //     caused by concurrent CURRENT or MANIFEST replacement.
  //   * When `allow_resumption = false`: The `output_directory` MUST be empty
  //     before calling this function. Any existing files (including resume
  //     state or output files from previous runs) in the directory may
  //     cause correctness errors as the compaction will start from scratch.
  // - `name`: Source database path
  // - `output_directory`: Client-selected output directory name
  // - `input`: Serialized compaction input information
  // - `output`: Serialized compaction result
  // - `override_options`: Configuration overrides for the operation
  //
  // Returns: Status of the compaction operation
  static Status OpenAndCompact(
      const OpenAndCompactOptions& options, const std::string& name,
      const std::string& output_directory, const std::string& input,
      std::string* output,
      const CompactionServiceOptionsOverride& override_options);

  // Experimental and subject to change
  // Open DB and trim data newer than specified timestamp.
  // The trim_ts specified the user-defined timestamp trim bound.
  // This API should only be used at timestamp enabled column families recovery.
  // If some input column families do not support timestamp, nothing will
  // be happened to them. The data with timestamp > trim_ts
  // will be removed after this API returns successfully.
  static Status OpenAndTrimHistory(
      const DBOptions& db_options, const std::string& dbname,
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr,
      std::string trim_ts);

  // Manually, synchronously attempt to resume DB writes after a write failure
  // to the underlying filesystem. See
  // https://github.com/meta/rocksdb/wiki/Background-Error-Handling
  //
  // Returns OK if writes are successfully resumed, or there was no
  // outstanding error to recover from. Returns underlying write error if
  // it is not recoverable.
  //
  // WART: Does not mix well with auto-resume. Will return Busy if an
  // auto-resume is in progress, without waiting for it to complete.
  // See DBOptions::max_bgerror_resume_count and
  // EventListener::OnErrorRecoveryBegin
  virtual Status Resume() { return Status::NotSupported(); }

  // Close the DB by releasing resources, closing files etc. This should be
  // called before calling the destructor so that the caller can get back a
  // status in case there are any errors. This will not fsync the WAL files.
  // If syncing is required, the caller must first call SyncWAL(), or Write()
  // using an empty write batch with WriteOptions.sync=true.
  // Regardless of the return status, the DB must be freed.
  //
  // If the return status is Aborted(), closing fails because there is
  // unreleased snapshot in the system. In this case, users can release
  // the unreleased snapshots and try again and expect it to succeed. For
  // other status, re-calling Close() will be no-op and return the original
  // close status. If the return status is NotSupported(), then the DB
  // implementation does cleanup in the destructor
  //
  // WaitForCompact() with WaitForCompactOptions.close_db=true will be a good
  // choice for users who want to wait for background work before closing
  // (rather than aborting and potentially redoing some work on re-open)
  virtual Status Close() { return Status::NotSupported(); }

  // ListColumnFamilies will open the DB specified by argument name
  // and return the list of all column families in that DB
  // through column_families argument. The ordering of
  // column families in column_families is unspecified.
  static Status ListColumnFamilies(const DBOptions& db_options,
                                   const std::string& name,
                                   std::vector<std::string>* column_families);

  // Abstract class ctor
  DB() {}
  // No copying allowed
  DB(const DB&) = delete;
  void operator=(const DB&) = delete;
  DB(DB&&) = delete;
  void operator=(DB&&) = delete;

  virtual ~DB();

  // Create a column_family and return the handle of column family
  // through the argument handle.
  // NOTE: creating many column families one-by-one is not recommended because
  // of quadratic overheads, such as writing a full OPTIONS file for all CFs
  // after each new CF creation. Use CreateColumnFamilies(), or DB::Open() with
  // create_missing_column_families=true.
  virtual Status CreateColumnFamily(const ColumnFamilyOptions& options,
                                    const std::string& column_family_name,
                                    ColumnFamilyHandle** handle);

  // Bulk create column families with the same column family options.
  // Return the handles of the column families through the argument handles.
  // In case of error, the request may succeed partially, and handles will
  // contain column family handles that it managed to create, and have size
  // equal to the number of created column families.
  virtual Status CreateColumnFamilies(
      const ColumnFamilyOptions& options,
      const std::vector<std::string>& column_family_names,
      std::vector<ColumnFamilyHandle*>* handles);

  // Bulk create column families.
  // Return the handles of the column families through the argument handles.
  // In case of error, the request may succeed partially, and handles will
  // contain column family handles that it managed to create, and have size
  // equal to the number of created column families.
  virtual Status CreateColumnFamilies(
      const std::vector<ColumnFamilyDescriptor>& column_families,
      std::vector<ColumnFamilyHandle*>* handles);

  // Drop a column family specified by column_family handle. This call
  // only records a drop record in the manifest and prevents the column
  // family from flushing and compacting.
  virtual Status DropColumnFamily(ColumnFamilyHandle* column_family);

  // Bulk drop column families. This call only records drop records in the
  // manifest and prevents the column families from flushing and compacting.
  // In case of error, the request may succeed partially. User may call
  // ListColumnFamilies to check the result.
  virtual Status DropColumnFamilies(
      const std::vector<ColumnFamilyHandle*>& column_families);

  // Release and deallocate a column family handle. A column family is only
  // removed once it is dropped (DropColumnFamily) and all handles have been
  // destroyed (DestroyColumnFamilyHandle). Use this method to destroy
  // column family handles (except for DefaultColumnFamily()!) before closing
  // a DB.
  virtual Status DestroyColumnFamilyHandle(ColumnFamilyHandle* column_family);

  // Set the database entry for "key" to "value".
  // If "key" already exists, it will be overwritten.
  // Returns OK on success, and a non-OK status on error.
  // Note: consider setting options.sync = true.
  virtual Status Put(const WriteOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     const Slice& value) = 0;
  virtual Status Put(const WriteOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     const Slice& ts, const Slice& value) = 0;
  virtual Status Put(const WriteOptions& options, const Slice& key,
                     const Slice& value) {
    return Put(options, DefaultColumnFamily(), key, value);
  }
  virtual Status Put(const WriteOptions& options, const Slice& key,
                     const Slice& ts, const Slice& value) {
    return Put(options, DefaultColumnFamily(), key, ts, value);
  }

  // Set the database entry for "key" in the column family specified by
  // "column_family" to the wide-column entity defined by "columns". If the key
  // already exists in the column family, it will be overwritten.
  // `columns` is a non-owning view. The backing storage for each column name
  // and value must remain valid until this method returns.
  //
  // Returns OK on success, and a non-OK status on error.
  virtual Status PutEntity(const WriteOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           const WideColumns& columns);
  // Split and store wide column entities in multiple column families (a.k.a.
  // AttributeGroups)
  virtual Status PutEntity(const WriteOptions& options, const Slice& key,
                           const AttributeGroups& attribute_groups);

  // Remove the database entry (if any) for "key".  Returns OK on
  // success, and a non-OK status on error.  It is not an error if "key"
  // did not exist in the database.
  // Note: consider setting options.sync = true.
  virtual Status Delete(const WriteOptions& options,
                        ColumnFamilyHandle* column_family,
                        const Slice& key) = 0;
  virtual Status Delete(const WriteOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        const Slice& ts) = 0;
  virtual Status Delete(const WriteOptions& options, const Slice& key) {
    return Delete(options, DefaultColumnFamily(), key);
  }
  virtual Status Delete(const WriteOptions& options, const Slice& key,
                        const Slice& ts) {
    return Delete(options, DefaultColumnFamily(), key, ts);
  }

  // Remove the database entry for "key". Requires that the key exists
  // and was not overwritten. Returns OK on success, and a non-OK status
  // on error.  It is not an error if "key" did not exist in the database.
  //
  // If a key is overwritten (by calling Put() multiple times), then the result
  // of calling SingleDelete() on this key is undefined.  SingleDelete() only
  // behaves correctly if there has been only one Put() for this key since the
  // previous call to SingleDelete() for this key.
  //
  // This feature is currently an experimental performance optimization
  // for a very specific workload.  It is up to the caller to ensure that
  // SingleDelete is only used for a key that is not deleted using Delete() or
  // written using Merge().  Mixing SingleDelete operations with Deletes and
  // Merges can result in undefined behavior.
  //
  // Note: consider setting options.sync = true.
  virtual Status SingleDelete(const WriteOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice& key) = 0;
  virtual Status SingleDelete(const WriteOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice& key, const Slice& ts) = 0;
  virtual Status SingleDelete(const WriteOptions& options, const Slice& key) {
    return SingleDelete(options, DefaultColumnFamily(), key);
  }
  virtual Status SingleDelete(const WriteOptions& options, const Slice& key,
                              const Slice& ts) {
    return SingleDelete(options, DefaultColumnFamily(), key, ts);
  }

  // Removes the database entries in the range ["begin_key", "end_key"), i.e.,
  // including "begin_key" and excluding "end_key". Returns OK on success, and
  // a non-OK status on error. It is not an error if the database does not
  // contain any existing data in the range ["begin_key", "end_key").
  //
  // If "end_key" comes before "start_key" according to the user's comparator,
  // a `Status::InvalidArgument` is returned.
  //
  // This feature is now usable in production, with the following caveats:
  // 1) Accumulating too many range tombstones in the memtable will degrade read
  // performance; this can be avoided by manually flushing occasionally.
  // 2) Limiting the maximum number of open files in the presence of range
  // tombstones can degrade read performance. To avoid this problem, set
  // max_open_files to -1 whenever possible.
  // 3) Incompatible with row_cache, will return Status::NotSupported() if
  // row_cache is configured.
  virtual Status DeleteRange(const WriteOptions& options,
                             ColumnFamilyHandle* column_family,
                             const Slice& begin_key, const Slice& end_key);
  virtual Status DeleteRange(const WriteOptions& options,
                             ColumnFamilyHandle* column_family,
                             const Slice& begin_key, const Slice& end_key,
                             const Slice& ts);
  virtual Status DeleteRange(const WriteOptions& options,
                             const Slice& begin_key, const Slice& end_key) {
    return DeleteRange(options, DefaultColumnFamily(), begin_key, end_key);
  }
  virtual Status DeleteRange(const WriteOptions& options,
                             const Slice& begin_key, const Slice& end_key,
                             const Slice& ts) {
    return DeleteRange(options, DefaultColumnFamily(), begin_key, end_key, ts);
  }

  // Merge the database entry for "key" with "value".  Returns OK on success,
  // and a non-OK status on error. The semantics of this operation is
  // determined by the user provided merge_operator when opening DB.
  // Note: consider setting options.sync = true.
  virtual Status Merge(const WriteOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       const Slice& value) = 0;
  virtual Status Merge(const WriteOptions& options, const Slice& key,
                       const Slice& value) {
    return Merge(options, DefaultColumnFamily(), key, value);
  }
  virtual Status Merge(const WriteOptions& /*options*/,
                       ColumnFamilyHandle* /*column_family*/,
                       const Slice& /*key*/, const Slice& /*ts*/,
                       const Slice& /*value*/);

  // Apply the specified updates atomically to the database.
  // If `updates` contains no update, WAL will still be synced if
  // options.sync=true.
  //
  // When the WAL is enabled, an IOError from the WAL write has a fundamentally
  // indeterminate outcome: storage may have accepted the complete WAL record
  // before the acknowledgement failed, so RocksDB cannot distinguish an
  // absent, incomplete, or complete record from the error alone. Normal DB
  // reads can continue, but the failed write is not made visible to them while
  // this DB instance remains open.
  //
  // However, the persisted DB (what is visible on reopen) is still in an
  // indeterminate state with respect to these updates until RocksDB reports
  // successful live resumption (see DB::Resume()) from a supported file-scoped
  // WAL error without closing or reopening the DB. If the DB is reopened, or
  // for any other WAL error that does not carry this durable-abandonment
  // guarantee, the application should rely on its own consistency-resolution
  // mechanism within the bounds of RocksDB's documented guarantees (see
  // WALRecoveryMode), such as idempotency, deduplication, or reconciliation.
  // After such a successful live resumption, RocksDB has durably abandoned the
  // failed write; retrying it is recommended to preserve one linear logical
  // history.
  //
  // For the lifetime of the open DB after supported file-scoped live
  // resumption, GetUpdatesSince() reports the reserved sequence range as a gap
  // and does not return a physically complete but abandoned record.
  //
  // Returns OK on success, non-OK on failure.
  // Note: consider setting options.sync = true.
  virtual Status Write(const WriteOptions& options, WriteBatch* updates) = 0;

  // Same as DB::Write, and takes a `UserWriteCallback` argument to allow
  // users to plug in custom logic in callback functions during the write.
  virtual Status WriteWithCallback(const WriteOptions& /*options*/,
                                   WriteBatch* /*updates*/,
                                   UserWriteCallback* /*user_write_cb*/) {
    return Status::NotSupported(
        "WriteWithCallback not implemented for this interface.");
  }

  // EXPERIMENTAL, subject to change
  // Ingest a WriteBatchWithIndex into DB, bypassing memtable writes for better
  // write performance. Useful when there is a large number of updates
  // in the write batch.
  // The WriteBatchWithIndex must be created with overwrite_key=true.
  // Currently this requires WriteOptions::disableWAL=true.
  // The following options are currently not supported:
  // - unordered_write
  // - enable_pipelined_write
  virtual Status IngestWriteBatchWithIndex(
      const WriteOptions& /*options*/,
      std::shared_ptr<WriteBatchWithIndex> /*wbwi*/) {
    return Status::NotSupported("IngestWriteBatchWithIndex not implemented.");
  }

  // If the column family specified by "column_family" contains an entry for
  // "key", return the corresponding value in "*value". If the entry is a plain
  // key-value, return the value as-is; if it is a wide-column entity, return
  // the value of its default anonymous column (see kDefaultWideColumnName) if
  // any, or an empty value otherwise.
  //
  // If timestamp is enabled and a non-null timestamp pointer is passed in,
  // timestamp is returned. If the underlying DB implementation doesn't
  // support returning timestamp and the timestamp argument is non-null,
  // a Status::NotSupported() error will be returned.
  //
  // Returns OK on success. Returns NotFound and an empty value in "*value" if
  // there is no entry for "key". Returns some other non-OK status on error.
  // NOTE: Pure virtual => was virtual before
  virtual Status Get(const ReadOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     PinnableSlice* value, std::string* timestamp) = 0;

  // The timestamp of the key is returned if a non-null timestamp pointer is
  // passed, and value is returned as a string
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual inline Status Get(const ReadOptions& options,
                            ColumnFamilyHandle* column_family, const Slice& key,
                            std::string* value, std::string* timestamp) final {
    assert(value != nullptr);
    PinnableSlice pinnable_val(value);
    assert(!pinnable_val.IsPinned());
    auto s = Get(options, column_family, key, &pinnable_val, timestamp);
    if (s.ok() && pinnable_val.IsPinned()) {
      value->assign(pinnable_val.data(), pinnable_val.size());
    }  // else value is already assigned
    return s;
  }

  inline Status GetWithMetadata(const ReadOptions& options,
                                ColumnFamilyHandle* column_family,
                                const Slice& key, std::string* value,
                                OutputMetadata* output_metadata) {
    if (output_metadata != nullptr &&
        output_metadata->newer_version_present.has_value()) {
      *output_metadata->newer_version_present = false;
    }
    if (value == nullptr) {
      return Status::InvalidArgument(
          "Cannot call GetWithMetadata with a null value");
    }
    PinnableSlice pinnable_val(value);
    assert(!pinnable_val.IsPinned());
    auto s = GetWithMetadata(options, column_family, key, &pinnable_val,
                             output_metadata);
    if (s.ok() && pinnable_val.IsPinned()) {
      value->assign(pinnable_val.data(), pinnable_val.size());
    }  // else value is already assigned
    return s;
  }

  // No timestamp, and value is returned in a PinnableSlice
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual Status Get(const ReadOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     PinnableSlice* value) final {
    return Get(options, column_family, key, value, nullptr);
  }

  // No timestamp, and the value is returned as a string
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual inline Status Get(const ReadOptions& options,
                            ColumnFamilyHandle* column_family, const Slice& key,
                            std::string* value) final {
    assert(value != nullptr);
    PinnableSlice pinnable_val(value);
    assert(!pinnable_val.IsPinned());
    auto s = Get(options, column_family, key, &pinnable_val);
    if (s.ok() && pinnable_val.IsPinned()) {
      value->assign(pinnable_val.data(), pinnable_val.size());
    }  // else value is already assigned
    return s;
  }

  // Gets a key in the default column family, returns the value as a string,
  // and no timestamp returned
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual Status Get(const ReadOptions& options, const Slice& key,
                     std::string* value) final {
    return Get(options, DefaultColumnFamily(), key, value);
  }

  // Gets a key in the default column family, returns the value as a string,
  // and timestamp of the key is returned if timestamp parameter is non-null
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual Status Get(const ReadOptions& options, const Slice& key,
                     std::string* value, std::string* timestamp) final {
    return Get(options, DefaultColumnFamily(), key, value, timestamp);
  }

  Status GetWithMetadata(const ReadOptions& options, const Slice& key,
                         std::string* value, OutputMetadata* output_metadata) {
    return GetWithMetadata(options, DefaultColumnFamily(), key, value,
                           output_metadata);
  }

  // If the column family specified by "column_family" contains an entry for
  // "key", return it as a wide-column entity in "*columns". If the entry is a
  // wide-column entity, return it as-is; if it is a plain key-value, return it
  // as an entity with a single anonymous column (see kDefaultWideColumnName)
  // which contains the value.
  //
  // Returns OK on success. Returns NotFound and an empty wide-column entity in
  // "*columns" if there is no entry for "key". Returns some other non-OK status
  // on error.
  virtual Status GetEntity(const ReadOptions& /* options */,
                           ColumnFamilyHandle* /* column_family */,
                           const Slice& /* key */,
                           PinnableWideColumns* /* columns */) {
    return Status::NotSupported("GetEntity not supported");
  }

  Status GetEntityWithMetadata(const ReadOptions& options, const Slice& key,
                               PinnableWideColumns* columns,
                               OutputMetadata* output_metadata) {
    return GetEntityWithMetadata(options, DefaultColumnFamily(), key, columns,
                                 output_metadata);
  }

  // Returns logically grouped wide-column entities per column family (a.k.a.
  // attribute groups) for a single key. PinnableAttributeGroups is a vector of
  // PinnableAttributeGroup. Each PinnableAttributeGroup will have
  // ColumnFamilyHandle* as input, and Status and PinnableWideColumns as output.
  virtual Status GetEntity(const ReadOptions& /* options */,
                           const Slice& /* key */,
                           PinnableAttributeGroups* /* result */) {
    return Status::NotSupported("GetEntity not supported");
  }

  // EXPERIMENTAL and subject to change
  //
  // Lazy variant of GetEntity(). If the column family contains an entry for
  // "key", returns it in "*result" as a LazyWideColumns: inline columns are
  // materialized zero-copy, but blob-backed columns are left as *unresolved
  // references* whose bytes are read only when explicitly pulled (by byte
  // range) via the LazyWideColumns read APIs (or, across keys,
  // LazyWideColumnsBatch). Columns that are
  // never pulled are never read from storage.
  //
  // Unlike GetEntity(), "*result" may be used after this call returns: it holds
  // a pin (like an iterator) so deferred reads stay resolvable. Destroy it
  // promptly to release that pin.
  //
  // Requires the DB's max_open_files == -1 (so table readers are immortal and
  // same-file/embedded blob references stay resolvable lazily); returns
  // InvalidArgument otherwise. Returns OK on success, NotFound (with an empty
  // "*result") if there is no entry for "key", or another non-OK status on
  // error.
  //
  // Limitations (in addition to being a wide-column API):
  //   * User-defined timestamps: wide-column entities do not support UDT --
  //     PutEntity() returns InvalidArgument on a column family with a
  //     user-defined-timestamp comparator, so no entity can exist there. This
  //     method performs the same read-timestamp validation as GetEntity() (both
  //     go through the same internal read path), so on such a column family it
  //     behaves exactly as GetEntity() would.
  //   * Transactions: there is no Transaction counterpart of this method; the
  //     lazy read APIs are available only directly on DB. Use GetEntity()
  //     (which Transaction does provide) for reads within a transaction.
  virtual Status GetEntityLazy(const ReadOptions& /* options */,
                               ColumnFamilyHandle* /* column_family */,
                               const Slice& /* key */,
                               LazyWideColumns* /* result */) {
    return Status::NotSupported("GetEntityLazy not supported");
  }

  // Populates the `merge_operands` array with all the merge operands in the DB
  // for `key`, or a customizable suffix of merge operands when
  // `GetMergeOperandsOptions::continue_cb` is set. The `merge_operands` array
  // will be populated in the order of insertion (older insertions first). The
  // number of entries populated in `merge_operands` will be assigned to
  // `*number_of_operands`.
  //
  // If the number of merge operands to return for `key` is greater than
  // `merge_operands_options.expected_max_number_of_operands`,
  // `merge_operands` is not populated and the return value is
  // `Status::Incomplete`. In that case, `*number_of_operands` will be assigned
  // the number of merge operands found in the DB for `key`.
  //
  // `merge_operands`- Points to an array of at-least
  //             merge_operands_options.expected_max_number_of_operands and the
  //             caller is responsible for allocating it.
  //
  // The caller should delete or `Reset()` the `merge_operands` entries when
  // they are no longer needed. All `merge_operands` entries must be destroyed
  // or `Reset()` before this DB is closed or destroyed.
  // OK status is returned if any merge operand is found.
  // NotFound status is returned if no merge operand is found.
  // Error status is returned if there is an error.
  virtual Status GetMergeOperands(
      const ReadOptions& options, ColumnFamilyHandle* column_family,
      const Slice& key, PinnableSlice* merge_operands,
      GetMergeOperandsOptions* get_merge_operands_options,
      int* number_of_operands) = 0;

  // Consistent Get of many keys across column families without the need
  // for an explicit snapshot. The main difference between this set of
  // MultiGet APis and the batched MultiGet APIs that follow are -
  // 1. The APIs take std::vector instead of C style array pointers
  // 2. Values are returned as std::string rather than PinnableSlice
  //
  // If keys[i] does not exist in the database, then the i'th returned
  // status will be one for which Status::IsNotFound() is true, and
  // (*values)[i] will be set to some arbitrary value (often ""). Otherwise,
  // the i'th returned status will have Status::ok() true, and (*values)[i]
  // will store the value associated with keys[i].
  //
  // (*values) will always be resized to be the same size as (keys).
  // Similarly, the number of returned statuses will be the number of keys.
  // If timestamps is non-null, the vector pointed to by it will be resized to
  // number of keys and filled with timestamps of the keys on return.
  // Note: keys will not be "de-duplicated". Duplicate keys will return
  // duplicate values in order, and may return different status values
  // in case there are errors.
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual std::vector<Status> MultiGet(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      const std::vector<Slice>& keys, std::vector<std::string>* values,
      std::vector<std::string>* timestamps) final {
    size_t num_keys = keys.size();
    std::vector<Status> statuses(num_keys);
    std::vector<PinnableSlice> pin_values(num_keys);

    values->resize(num_keys);
    if (timestamps) {
      timestamps->resize(num_keys);
    }
    MultiGet(options, num_keys,
             const_cast<ColumnFamilyHandle**>(column_families.data()),
             keys.data(), pin_values.data(),
             timestamps ? timestamps->data() : nullptr, statuses.data(),
             /*sorted_input=*/false);
    for (size_t i = 0; i < num_keys; ++i) {
      if (statuses[i].ok()) {
        (*values)[i].assign(pin_values[i].data(), pin_values[i].size());
      }
    }
    return statuses;
  }

  std::vector<Status> MultiGetWithMetadata(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      const std::vector<Slice>& keys, std::vector<std::string>* values,
      MultiGetOutputMetadata* output_metadata) {
    size_t num_keys = keys.size();
    values->resize(num_keys);
    if (column_families.size() != num_keys) {
      if (output_metadata != nullptr) {
        if (output_metadata->timestamps.has_value()) {
          output_metadata->timestamps->resize(num_keys);
        }
        if (output_metadata->newer_version_present.has_value()) {
          output_metadata->newer_version_present->assign(num_keys, false);
        }
      }
      return std::vector<Status>(
          num_keys,
          Status::InvalidArgument("Number of column families does not match "
                                  "number of keys"));
    }

    std::vector<Status> statuses(num_keys);
    std::vector<PinnableSlice> pin_values(num_keys);

    MultiGetWithMetadata(options, num_keys, column_families.data(), keys.data(),
                         pin_values.data(), statuses.data(), output_metadata,
                         /*sorted_input=*/false);
    for (size_t i = 0; i < num_keys; ++i) {
      if (statuses[i].ok()) {
        (*values)[i].assign(pin_values[i].data(), pin_values[i].size());
      }
    }
    return statuses;
  }

  // No timestamps are returned
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual std::vector<Status> MultiGet(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_family,
      const std::vector<Slice>& keys, std::vector<std::string>* values) final {
    values->resize(keys.size());
    return MultiGet(options, column_family, keys, values, nullptr);
  }

  // MultiGet for default column family, no timestamps returned
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual std::vector<Status> MultiGet(const ReadOptions& options,
                                       const std::vector<Slice>& keys,
                                       std::vector<std::string>* values) final {
    values->resize(keys.size());
    return MultiGet(
        options,
        std::vector<ColumnFamilyHandle*>(keys.size(), DefaultColumnFamily()),
        keys, values);
  }

  std::vector<Status> MultiGetWithMetadata(
      const ReadOptions& options, const std::vector<Slice>& keys,
      std::vector<std::string>* values,
      MultiGetOutputMetadata* output_metadata) {
    values->resize(keys.size());
    return MultiGetWithMetadata(
        options,
        std::vector<ColumnFamilyHandle*>(keys.size(), DefaultColumnFamily()),
        keys, values, output_metadata);
  }

  // MultiGet for default column family
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual std::vector<Status> MultiGet(
      const ReadOptions& options, const std::vector<Slice>& keys,
      std::vector<std::string>* values,
      std::vector<std::string>* timestamps) final {
    values->resize(keys.size());
    return MultiGet(
        options,
        std::vector<ColumnFamilyHandle*>(keys.size(), DefaultColumnFamily()),
        keys, values, timestamps);
  }

  // Overloaded MultiGet API that improves performance by batching operations
  // in the read path for greater efficiency. Currently, only the block based
  // table format with full filters are supported. Other table formats such
  // as plain table, block based table with block based filters and
  // partitioned indexes will still work, but will not get any performance
  // benefits.
  // Parameters -
  // options - ReadOptions
  // num_keys - Number of keys to lookup
  // column_families - Pointer to C style array of ColumnFamilyHandle* that
  //                   the keys belong to.
  // keys - Pointer to C style array of key Slices with num_keys elements
  // values - Pointer to C style array of PinnableSlices with num_keys elements
  // timestamps - Pointer to C style array of std::string that, if non-null and
  //              timestamps are enabled, will be filled with timestamps of the
  //              keys on return. The array should be sized to num_keys entries
  //              by the caller.
  // statuses - Pointer to C style array of Status with num_keys elements
  // sorted_input - If true, it means the input keys are already sorted by key
  //                order, so the MultiGet() API doesn't have to sort them
  //                again. If false, the keys will be copied and sorted
  //                internally by the API - the input array will not be
  //                modified

  // NOTE: Pure virtual => was virtual (optional). If the concrete
  // implementation
  //       doesn't support returning timestamps, and the timestamps paramater is
  //       non-null, it should return Status::NotSupported() for all the keys.
  virtual void MultiGet(const ReadOptions& options, const size_t num_keys,
                        ColumnFamilyHandle** column_families, const Slice* keys,
                        PinnableSlice* values, std::string* timestamps,
                        Status* statuses, const bool sorted_input = false) = 0;

  // MultiGet for single column family
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual void MultiGet(const ReadOptions& options,
                        ColumnFamilyHandle* column_family,
                        const size_t num_keys, const Slice* keys,
                        PinnableSlice* values, std::string* timestamps,
                        Status* statuses,
                        const bool sorted_input = false) final;

  // MultiGet for single column family with optional output metadata vectors.
  // Non-null vectors in output_metadata are resized to num_keys entries.
  void MultiGetWithMetadata(const ReadOptions& options,
                            ColumnFamilyHandle* column_family,
                            const size_t num_keys, const Slice* keys,
                            PinnableSlice* values, Status* statuses,
                            MultiGetOutputMetadata* output_metadata,
                            const bool sorted_input = false);

  // MultiGet for single column family, no timestamps returned
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual void MultiGet(const ReadOptions& options,
                        ColumnFamilyHandle* column_family,
                        const size_t num_keys, const Slice* keys,
                        PinnableSlice* values, Status* statuses,
                        const bool sorted_input = false) final {
    MultiGet(options, column_family, num_keys, keys, values, nullptr, statuses,
             sorted_input);
  }

  // Multiple column families, no timestamps returned
  // NOTE: virtual final => disallow override (was previously allowed)
  virtual void MultiGet(const ReadOptions& options, const size_t num_keys,
                        ColumnFamilyHandle** column_families, const Slice* keys,
                        PinnableSlice* values, Status* statuses,
                        const bool sorted_input = false) final {
    MultiGet(options, num_keys, column_families, keys, values, nullptr,
             statuses, sorted_input);
  }

  // Batched MultiGet-like API that returns wide-column entities from a single
  // column family. For any given "key[i]" in "keys" (where 0 <= "i" <
  // "num_keys"), if the column family specified by "column_family" contains an
  // entry, it is returned it as a wide-column entity in "results[i]". If the
  // entry is a wide-column entity, it is returned as-is; if it is a plain
  // key-value, it is returned as an entity with a single anonymous column (see
  // kDefaultWideColumnName) which contains the value.
  //
  // "statuses[i]" is set to OK if "keys[i]" is successfully retrieved. It is
  // set to NotFound and an empty wide-column entity is returned in "results[i]"
  // if there is no entry for "keys[i]". Finally, "statuses[i]" is set to some
  // other non-OK status on error.
  //
  // If "keys" are sorted according to the column family's comparator, the
  // "sorted_input" flag can be set for a small performance improvement.
  //
  // Note that it is the caller's responsibility to ensure that "keys",
  // "results", and "statuses" point to "num_keys" number of contiguous objects
  // (Slices, PinnableWideColumns, and Statuses respectively).
  virtual void MultiGetEntity(const ReadOptions& /* options */,
                              ColumnFamilyHandle* /* column_family */,
                              size_t num_keys, const Slice* /* keys */,
                              PinnableWideColumns* /* results */,
                              Status* statuses,
                              bool /* sorted_input */ = false) {
    for (size_t i = 0; i < num_keys; ++i) {
      statuses[i] = Status::NotSupported("MultiGetEntity not supported");
    }
  }

  // EXPERIMENTAL and subject to change
  //
  // Lazy, batched peer of MultiGetEntity() (see GetEntityLazy() for the lazy
  // semantics, the required pin, and the max_open_files == -1 requirement).
  // "*result" is filled with "num_keys" per-key entities: "(*result)[i]"
  // is the LazyWideColumns for "keys[i]" (blob-backed columns left as
  // unresolved references), and "statuses[i]" is set to OK / NotFound / an
  // error as in MultiGetEntity(). The per-key entities are owned by "*result"
  // and are valid only while it is. Resolve references across keys together via
  // LazyWideColumnsBatch::MultiResolve.
  //
  // The caller must ensure "keys" and "statuses" point to "num_keys" contiguous
  // objects.
  virtual void MultiGetEntityLazy(const ReadOptions& /* options */,
                                  ColumnFamilyHandle* /* column_family */,
                                  size_t num_keys, const Slice* /* keys */,
                                  LazyWideColumnsBatch* /* result */,
                                  Status* statuses,
                                  bool /* sorted_input */ = false) {
    for (size_t i = 0; i < num_keys; ++i) {
      statuses[i] = Status::NotSupported("MultiGetEntityLazy not supported");
    }
  }

  // Batched MultiGet-like API that returns wide-column entities potentially
  // from multiple column families. For any given "key[i]" in "keys" (where 0 <=
  // "i" < "num_keys"), if the column family specified by "column_families[i]"
  // contains an entry, it is returned it as a wide-column entity in
  // "results[i]". If the entry is a wide-column entity, it is returned as-is;
  // if it is a plain key-value, it is returned as an entity with a single
  // anonymous column (see kDefaultWideColumnName) which contains the value.
  //
  // "statuses[i]" is set to OK if "keys[i]" is successfully retrieved. It is
  // set to NotFound and an empty wide-column entity is returned in "results[i]"
  // if there is no entry for "keys[i]". Finally, "statuses[i]" is set to some
  // other non-OK status on error.
  //
  // If "keys" are sorted by column family id and within each column family,
  // according to the column family's comparator, the "sorted_input" flag can be
  // set for a small performance improvement.
  //
  // Note that it is the caller's responsibility to ensure that
  // "column_families", "keys", "results", and "statuses" point to "num_keys"
  // number of contiguous objects (ColumnFamilyHandle pointers, Slices,
  // PinnableWideColumns, and Statuses respectively).
  virtual void MultiGetEntity(const ReadOptions& /* options */, size_t num_keys,
                              ColumnFamilyHandle** /* column_families */,
                              const Slice* /* keys */,
                              PinnableWideColumns* /* results */,
                              Status* statuses,
                              bool /* sorted_input */ = false) {
    for (size_t i = 0; i < num_keys; ++i) {
      statuses[i] = Status::NotSupported("MultiGetEntity not supported");
    }
  }

  // MultiGetEntity for a single column family with optional output metadata.
  // See the multiple column family MultiGetEntityWithMetadata() below.
  void MultiGetEntityWithMetadata(const ReadOptions& options,
                                  ColumnFamilyHandle* column_family,
                                  size_t num_keys, const Slice* keys,
                                  PinnableWideColumns* results,
                                  Status* statuses,
                                  MultiGetOutputMetadata* output_metadata,
                                  bool sorted_input = false);

  // Batched MultiGet-like API that returns attribute groups.
  // An "attribute group" refers to a logical grouping of wide-column entities
  // within RocksDB. These attribute groups are implemented using column
  // families. Attribute group allows users to group wide-columns based on
  // various criteria, such as similar access patterns or data types
  //
  // The input is a list of keys and PinnableAttributeGroups. For any given
  // keys[i] (where 0 <= i < num_keys), results[i] will contain result for the
  // ith key. Each result will be returned as PinnableAttributeGroups.
  // PinnableAttributeGroups is a vector of PinnableAttributeGroup. Each
  // PinnableAttributeGroup will contain a ColumnFamilyHandle pointer, Status
  // and PinnableWideColumns.
  //
  // Note that it is the caller's responsibility to ensure that
  // "keys" and "results" have the same "num_keys" number of objects. Also
  // PinnableAttributeGroup needs to have ColumnFamilyHandle pointer set
  // properly to get the corresponding wide columns from the column family.
  virtual void MultiGetEntity(const ReadOptions& /* options */, size_t num_keys,
                              const Slice* /* keys */,
                              PinnableAttributeGroups* results) {
    for (size_t i = 0; i < num_keys; ++i) {
      for (size_t j = 0; j < results[i].size(); ++j) {
        results[i][j].SetStatus(
            Status::NotSupported("MultiGetEntity not supported"));
      }
    }
  }

  // If the key definitely does not exist in the database, then this method
  // returns false, else true. If the caller wants to obtain value when the key
  // is found in memory, a bool for 'value_found' must be passed. 'value_found'
  // will be true on return if value has been set properly.
  // This check is potentially lighter-weight than invoking DB::Get(). One way
  // to make this lighter weight is to avoid doing any IOs.
  // Default implementation here returns true and sets 'value_found' to false
  virtual bool KeyMayExist(const ReadOptions& /*options*/,
                           ColumnFamilyHandle* /*column_family*/,
                           const Slice& /*key*/, std::string* /*value*/,
                           std::string* /*timestamp*/,
                           bool* value_found = nullptr) {
    if (value_found != nullptr) {
      *value_found = false;
    }
    return true;
  }

  virtual bool KeyMayExist(const ReadOptions& options,
                           ColumnFamilyHandle* column_family, const Slice& key,
                           std::string* value, bool* value_found = nullptr) {
    return KeyMayExist(options, column_family, key, value,
                       /*timestamp=*/nullptr, value_found);
  }

  virtual bool KeyMayExist(const ReadOptions& options, const Slice& key,
                           std::string* value, bool* value_found = nullptr) {
    return KeyMayExist(options, DefaultColumnFamily(), key, value, value_found);
  }

  virtual bool KeyMayExist(const ReadOptions& options, const Slice& key,
                           std::string* value, std::string* timestamp,
                           bool* value_found = nullptr) {
    return KeyMayExist(options, DefaultColumnFamily(), key, value, timestamp,
                       value_found);
  }

  // Return a heap-allocated iterator over the contents of the database.
  // The result of NewIterator() is initially invalid (caller must
  // call one of the Seek methods on the iterator before using it).
  //
  // Caller should delete the iterator when it is no longer needed.
  // The returned iterator should be deleted before this db is destroyed.
  virtual Iterator* NewIterator(const ReadOptions& options,
                                ColumnFamilyHandle* column_family) = 0;
  virtual Iterator* NewIterator(const ReadOptions& options) {
    return NewIterator(options, DefaultColumnFamily());
  }
  // Returns iterators from a consistent database state across multiple
  // column families. Iterators are heap allocated and need to be deleted
  // before the db is destroyed. For a secondary DB, the iterators use one
  // published read view without waiting for a concurrent catch-up and do not
  // support Iterator::Refresh(). This does not strengthen secondary recovery's
  // consistency guarantees; WAL replay can stop before all column families
  // reach the same sequence.
  virtual Status NewIterators(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families,
      std::vector<Iterator*>* iterators) = 0;

  // Returns iterators from a consistent database state across multiple
  // column families, using the corresponding ReadOptions for each column
  // family. The two input vectors must have the same size. All snapshots must
  // be null or point to the same Snapshot, and all tailing settings must be
  // the same. Other ReadOptions fields may differ between column families.
  // Iterators are heap allocated and need to be deleted before the db is
  // destroyed. For a secondary DB, the iterators use one published read view
  // without waiting for a concurrent catch-up and do not support
  // Iterator::Refresh(). This does not strengthen secondary recovery's
  // consistency guarantees; WAL replay can stop before all column families
  // reach the same sequence.
  virtual Status NewIterators(
      const std::vector<ReadOptions>& /*read_options*/,
      const std::vector<ColumnFamilyHandle*>& /*column_families*/,
      std::vector<Iterator*>* /*iterators*/) {
    return Status::NotSupported(
        "Per-column-family ReadOptions are not supported by this DB");
  }

  // Return a cross-column-family iterator from a consistent database state.
  //
  // If a key exists in more than one column family, value() will be determined
  // by the wide column value of kDefaultColumnName after coalesced as described
  // below.
  //
  // Each wide column will be independently shadowed by the CFs.
  // For example, if CF1 has "key_1" ==> {"col_1": "foo",
  // "col_2", "baz"} and CF2 has "key_1" ==> {"col_2": "quux", "col_3", "bla"},
  // and when the iterator is at key_1, columns() will return
  // {"col_1": "foo", "col_2", "quux", "col_3", "bla"}
  // In this example, value() will be empty, because none of them have values
  // for kDefaultColumnName
  virtual std::unique_ptr<Iterator> NewCoalescingIterator(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) = 0;

  // A cross-column-family iterator that collects and returns attribute groups
  // for each key in order provided by comparator
  virtual std::unique_ptr<AttributeGroupIterator> NewAttributeGroupIterator(
      const ReadOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) = 0;

  // Get an iterator that scans multiple key ranges. The scan ranges should
  // be in increasing order of start key. See multi_scan_iterator.h for more
  // details. For optimal performance, ensure that either all entries in
  // scan_opts specify the range limit, or none of them do.
  //
  // NOTE: NOT YET SUPPORTED in DBs using user timestamp (see
  // Comparator::timestamp_size())
  //
  // NOTE: iterate_upper_bound in ReadOptions will
  // be ignored. Instead, the range.limit in ScanOptions is consulted to
  // determine the upper bound key, if specified.
  //
  // Example usage -
  //  std::vector<ScanOptions> scans{{.start = Slice("bar")},
  //                              {.start = Slice("foo")}};
  //  std::unique_ptr<MultiScan> iter.reset(
  //                                      db->NewMultiScan());
  //  try {
  //    for (auto scan : *iter) {
  //      for (auto it : scan) {
  //        // Do something with key - it.first
  //        // Do something with value - it.second
  //      }
  //    }
  //  } catch (MultiScanException& ex) {
  //    // Check ex.status()
  //  } catch (std::logic_error& ex) {
  //    // Check ex.what()
  //  }
  virtual std::unique_ptr<MultiScan> NewMultiScan(
      const ReadOptions& /*options*/, ColumnFamilyHandle* column_family,
      const MultiScanArgs& /*scan_opts*/) {
    std::unique_ptr<Iterator> iter(NewErrorIterator(Status::NotSupported()));
    std::unique_ptr<MultiScan> ms_iter = std::make_unique<MultiScan>(
        column_family->GetComparator(), std::move(iter));
    return ms_iter;
  }

  // EXPERIMENTAL
  //
  // RocksDB async read variants of Get and MultiGet. The default implementation
  // uses the native coroutine capability when exposed and a FileSystem read
  // executor is available, and otherwise invokes the callback synchronously
  // before returning.
  //
  // Full async file IO requires RocksDB to be built with coroutine support, a
  // DB implementation that exposes the native coroutine capability, a
  // configured FileSystem read executor, and an underlying FileSystem that
  // implements FSRandomAccessFile::SubmitReadAsync(). When the native
  // coroutine capability and a read executor are available, RocksDB can run an
  // internal read coroutine on the read executor, suspend while async file IO
  // is outstanding, and resume when the filesystem signals completion. A call
  // made on a read executor thread starts the read coroutine on that thread
  // before returning. Without a native coroutine capability or read executor,
  // the default implementation delegates to the synchronous Get/MultiGet path
  // and invokes the callback inline before returning. The callback is invoked
  // after the requested statuses and output buffers have been populated. The
  // default FileSystem creates its read executor only for a positive
  // `DBOptions::read_io_executor_threads` (default 0), so set it before
  // opening the DB to use async file IO and to size the executor for the
  // workload.
  //
  // Only selected data-block file reads can be issued asynchronously. Other
  // work in the read path, including waiting for DB or cache locks, opening
  // files, reading table metadata or blobs, waiting for caches, and invoking
  // event listeners or other user callbacks, may block the thread running the
  // request.
  //
  // Callers must keep the DB, callback, inputs, and output buffers alive until
  // the callback returns. The callback may run inline before the async method
  // returns, or later from the implementation's completion path. Callbacks must
  // not invoke another async read.
  //
  // STATS:
  // When enabled through the calling thread's stats configuration,
  // get_perf_context() and get_iostats_context() contain metrics for this
  // request only while OnComplete() runs. Copy any needed metrics before the
  // callback returns. Some scoped CPU metrics may be missing (e.g.
  // `block_read_cpu_time`).
  //
  // Enabling stats for async reads is generally more expensive because each
  // request needs a separate stats context. Stats configuration (e.g. perf
  // level) is read when the async call begins.
  //
  // Callers must set the desired configuration for each async read instead of
  // relying on TLS state left by an earlier async read. Disable both perf and
  // IO stats before a call when no stats are needed. Async reads reset the
  // calling thread's configuration to disabled.
  //
  // An async read records PerfContext::get_cpu_nanos when the perf level is at
  // least kEnableTimeAndCPUTimeExceptForMutex, or after
  // SetAsyncReadCPUTimeEnabled(true) (see rocksdb/perf_level.h).
  class AsyncCallback {
   public:
    virtual ~AsyncCallback() = default;
    virtual void OnComplete() = 0;
  };

  virtual void GetAsync(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        PinnableSlice* value, std::string* timestamp,
                        Status& status, AsyncCallback& callback);

  virtual void GetAsync(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        std::string* value, std::string* timestamp,
                        Status& status, AsyncCallback& callback) {
    class CallbackWrapper final : public AsyncCallback {
     public:
      CallbackWrapper(std::string* value, Status& status,
                      AsyncCallback& callback)
          : value_(value),
            pinnable_value_(value),
            status_(status),
            callback_(callback) {}

      PinnableSlice* value() { return &pinnable_value_; }

      void OnComplete() override {
        std::unique_ptr<CallbackWrapper> self(this);
        if (status_.ok() && pinnable_value_.IsPinned()) {
          value_->assign(pinnable_value_.data(), pinnable_value_.size());
        }
        AsyncCallback& callback = callback_;
        self.reset();
        callback.OnComplete();
      }

     private:
      std::string* value_;
      PinnableSlice pinnable_value_;
      Status& status_;
      AsyncCallback& callback_;
    };

    assert(value != nullptr);
    auto* wrapper = new CallbackWrapper(value, status, callback);
    GetAsync(options, column_family, key, wrapper->value(), timestamp, status,
             *wrapper);
  }

  virtual void GetAsync(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        PinnableSlice* value, Status& status,
                        AsyncCallback& callback) {
    GetAsync(options, column_family, key, value, nullptr, status, callback);
  }

  virtual void GetAsync(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, const Slice& key,
                        std::string* value, Status& status,
                        AsyncCallback& callback) {
    GetAsync(options, column_family, key, value, nullptr, status, callback);
  }

  virtual void GetAsync(const ReadOptions& options, const Slice& key,
                        std::string* value, Status& status,
                        AsyncCallback& callback) {
    GetAsync(options, DefaultColumnFamily(), key, value, status, callback);
  }

  virtual void GetAsync(const ReadOptions& options, const Slice& key,
                        std::string* value, std::string* timestamp,
                        Status& status, AsyncCallback& callback) {
    GetAsync(options, DefaultColumnFamily(), key, value, timestamp, status,
             callback);
  }

  virtual void MultiGetAsync(const ReadOptions& options, const size_t num_keys,
                             ColumnFamilyHandle** column_families,
                             const Slice* keys, PinnableSlice* values,
                             std::string* timestamps, Status* statuses,
                             const bool sorted_input, AsyncCallback& callback);

  virtual void MultiGetAsync(const ReadOptions& options, const size_t num_keys,
                             ColumnFamilyHandle** column_families,
                             const Slice* keys, PinnableSlice* values,
                             Status* statuses, const bool sorted_input,
                             AsyncCallback& callback) {
    MultiGetAsync(options, num_keys, column_families, keys, values, nullptr,
                  statuses, sorted_input, callback);
  }

  virtual void MultiGetAsync(const ReadOptions& options, const size_t num_keys,
                             ColumnFamilyHandle** column_families,
                             const Slice* keys, PinnableSlice* values,
                             std::string* timestamps, Status* statuses,
                             AsyncCallback& callback) {
    MultiGetAsync(options, num_keys, column_families, keys, values, timestamps,
                  statuses, /*sorted_input=*/false, callback);
  }

  virtual void MultiGetAsync(const ReadOptions& options, const size_t num_keys,
                             ColumnFamilyHandle** column_families,
                             const Slice* keys, PinnableSlice* values,
                             Status* statuses, AsyncCallback& callback) {
    MultiGetAsync(options, num_keys, column_families, keys, values, nullptr,
                  statuses, /*sorted_input=*/false, callback);
  }

  // Return a handle to the current DB state.  Iterators created with
  // this handle will all observe a stable snapshot of the current DB
  // state.  The caller must call ReleaseSnapshot(result) when the
  // snapshot is no longer needed.
  //
  // nullptr will be returned if the DB fails to take a snapshot or does
  // not support snapshot (eg: inplace_update_support enabled).
  virtual const Snapshot* GetSnapshot() = 0;

  // Release a previously acquired snapshot.  The caller must not
  // use "snapshot" after this call.
  virtual void ReleaseSnapshot(const Snapshot* snapshot) = 0;

  // Contains all valid property arguments for GetProperty() or
  // GetMapProperty(). Each is a "string" property for retrieval with
  // GetProperty() unless noted as a "map" property, for GetMapProperty().
  //
  // NOTE: Property names cannot end in numbers since those are interpreted as
  //       arguments, e.g., see kNumFilesAtLevelPrefix.
  struct Properties {
    //  "rocksdb.num-files-at-level<N>" - returns string containing the number
    //      of files at level <N>, where <N> is an ASCII representation of a
    //      level number (e.g., "0").
    static const std::string kNumFilesAtLevelPrefix;

    //  "rocksdb.compression-ratio-at-level<N>" - returns string containing the
    //      compression ratio of data at level <N>, where <N> is an ASCII
    //      representation of a level number (e.g., "0"). Here, compression
    //      ratio is defined as uncompressed data size / compressed file size.
    //      Returns "-1.0" if no open files at level <N>.
    static const std::string kCompressionRatioAtLevelPrefix;

    //  "rocksdb.stats" - returns a multi-line string containing the data
    //      described by kCFStats followed by the data described by kDBStats.
    static const std::string kStats;

    //  "rocksdb.sstables" - returns a multi-line string summarizing current
    //      SST files.
    static const std::string kSSTables;

    //  "rocksdb.cfstats" - Raw data from "rocksdb.cfstats-no-file-histogram"
    //      and "rocksdb.cf-file-histogram" as a "map" property.
    static const std::string kCFStats;

    //  "rocksdb.cfstats-no-file-histogram" - returns a multi-line string with
    //      general column family stats per-level over db's lifetime ("L<n>"),
    //      aggregated over db's lifetime ("Sum"), and aggregated over the
    //      interval since the last retrieval ("Int").
    static const std::string kCFStatsNoFileHistogram;

    //  "rocksdb.cf-file-histogram" - print out how many file reads to every
    //      level, as well as the histogram of latency of single requests.
    static const std::string kCFFileHistogram;

    // "rocksdb.cf-write-stall-stats" - returns a multi-line string or
    //      map with statistics on CF-scope write stalls for a given CF
    // See`WriteStallStatsMapKeys` for structured representation of keys
    // available in the map form.
    static const std::string kCFWriteStallStats;

    // "rocksdb.db-write-stall-stats" - returns a multi-line string or
    //      map with statistics on DB-scope write stalls
    // See`WriteStallStatsMapKeys` for structured representation of keys
    // available in the map form.
    static const std::string kDBWriteStallStats;

    //  "rocksdb.dbstats" - As a string property, returns a multi-line string
    //      with general database stats, both cumulative (over the db's
    //      lifetime) and interval (since the last retrieval of kDBStats).
    //      As a map property, returns cumulative stats only and does not
    //      update the baseline for the interval stats.
    static const std::string kDBStats;

    //  "rocksdb.levelstats" - returns multi-line string containing the number
    //      of files per level and total size of each level (MB).
    static const std::string kLevelStats;

    //  "rocksdb.block-cache-entry-stats" - returns a multi-line string or
    //      map with statistics on block cache usage. See
    //      `BlockCacheEntryStatsMapKeys` for structured representation of keys
    //      available in the map form.
    static const std::string kBlockCacheEntryStats;

    //  "rocksdb.fast-block-cache-entry-stats" - same as above, but returns
    //      stale values more frequently to reduce overhead and latency.
    static const std::string kFastBlockCacheEntryStats;

    //  "rocksdb.num-immutable-mem-table" - returns number of immutable
    //      memtables that have not yet been flushed.
    static const std::string kNumImmutableMemTable;

    //  "rocksdb.num-immutable-mem-table-flushed" - returns number of immutable
    //      memtables that have already been flushed.
    static const std::string kNumImmutableMemTableFlushed;

    //  "rocksdb.mem-table-flush-pending" - returns 1 if a memtable flush is
    //      pending; otherwise, returns 0.
    static const std::string kMemTableFlushPending;

    //  "rocksdb.num-running-flushes" - returns the number of currently running
    //      flushes.
    static const std::string kNumRunningFlushes;

    //  "rocksdb.compaction-pending" - returns 1 if at least one compaction is
    //      pending; otherwise, returns 0.
    static const std::string kCompactionPending;

    //  "rocksdb.num-running-compactions" - returns the number of currently
    //      running compactions.
    static const std::string kNumRunningCompactions;

    //  "rocksdb.num-running-remote-compactions" - returns the number of
    //      compaction service jobs currently waiting in
    //      `CompactionService::Wait()`. Remote work is scheduled per
    //      subcompaction, so a single compaction may contribute more than one
    //      to this count. Always 0 when no `compaction_service` is configured.
    static const std::string kNumRunningRemoteCompactions;

    //  "rocksdb.num-remote-compaction-pool-threads" - returns the thread count
    //      of the process-wide remote compaction pool, including idle workers
    //      and coordinators waiting for local fallback. This value is shared
    //      by all DBs and must not be summed across DBs. Returns 0 before first
    //      use and after releasing all idle workers.
    static const std::string kNumRemoteCompactionPoolThreads;

    //  "rocksdb.num-running-bottom-compactions" - returns the number of
    //      currently running bottom-priority compactions.
    static const std::string kNumRunningBottomCompactions;

    //  "rocksdb.num-running-compaction-sorted-runs" - returns the number of
    //  sorted runs being processed by currently running compactions.
    static const std::string kNumRunningCompactionSortedRuns;

    //  "rocksdb.compaction-abort-count" - returns the current value of the
    //      compaction abort counter.
    static const std::string kCompactionAbortCount;

    //  "rocksdb.num-unscheduled-compactions" - returns the number of
    //      compactions waiting in the DB's internal compaction queue but not
    //      yet assigned to a background job. This is a DB-wide value, not
    //      per-column family.
    static const std::string kNumUnscheduledCompactions;

    //  "rocksdb.background-errors" - returns accumulated number of background
    //      errors.
    static const std::string kBackgroundErrors;

    //  "rocksdb.cur-size-active-mem-table" - returns approximate size of active
    //      memtable (bytes).
    static const std::string kCurSizeActiveMemTable;

    //  "rocksdb.cur-size-all-mem-tables" - returns approximate size of active
    //      and unflushed immutable memtables (bytes).
    static const std::string kCurSizeAllMemTables;

    //  "rocksdb.size-all-mem-tables" - returns approximate size of active,
    //      unflushed immutable, and pinned immutable memtables (bytes).
    static const std::string kSizeAllMemTables;

    //  "rocksdb.num-entries-active-mem-table" - returns total number of entries
    //      in the active memtable.
    static const std::string kNumEntriesActiveMemTable;

    //  "rocksdb.num-entries-imm-mem-tables" - returns total number of entries
    //      in the unflushed immutable memtables.
    static const std::string kNumEntriesImmMemTables;

    //  "rocksdb.num-deletes-active-mem-table" - returns total number of delete
    //      entries in the active memtable.
    static const std::string kNumDeletesActiveMemTable;

    //  "rocksdb.num-deletes-imm-mem-tables" - returns total number of delete
    //      entries in the unflushed immutable memtables.
    static const std::string kNumDeletesImmMemTables;

    //  "rocksdb.estimate-num-keys" - returns estimated number of total keys in
    //      the active and unflushed immutable memtables and storage.
    static const std::string kEstimateNumKeys;

    //  "rocksdb.estimate-table-readers-mem" - returns estimated memory used for
    //      reading SST tables, excluding memory used in block cache (e.g.,
    //      filter and index blocks).
    static const std::string kEstimateTableReadersMem;

    //  "rocksdb.is-file-deletions-enabled" - returns 0 if deletion of obsolete
    //      files is enabled; otherwise, returns a non-zero number.
    //  This name may be misleading because true(non-zero) means disable,
    //  but we keep the name for backward compatibility.
    static const std::string kIsFileDeletionsEnabled;

    //  "rocksdb.num-snapshots" - returns number of unreleased snapshots of the
    //      database.
    static const std::string kNumSnapshots;

    //  "rocksdb.oldest-snapshot-time" - returns number representing the
    //      approximate Unix timestamp of the oldest unreleased snapshot. The
    //      result can be approximate when snapshot creation is concurrent or
    //      the wall clock moves backward.
    static const std::string kOldestSnapshotTime;

    //  "rocksdb.oldest-snapshot-sequence" - returns number representing
    //      sequence number of oldest unreleased snapshot.
    static const std::string kOldestSnapshotSequence;

    //  "rocksdb.num-live-versions" - returns number of live versions. `Version`
    //      is an internal data structure. See version_set.h for details. More
    //      live versions often mean more SST files are held from being deleted,
    //      by iterators or unfinished compactions.
    static const std::string kNumLiveVersions;

    //  "rocksdb.current-super-version-number" - returns number of current LSM
    //  version. It is a uint64_t integer number, incremented after there is
    //  any change to the LSM tree. The number is not preserved after restarting
    //  the DB. After DB restart, it will start from 0 again.
    static const std::string kCurrentSuperVersionNumber;

    //  "rocksdb.estimate-live-data-size" - returns an estimate of the amount of
    //      live data in bytes. For BlobDB, it also includes the exact value of
    //      live bytes in the blob files of the version.
    static const std::string kEstimateLiveDataSize;

    //  "rocksdb.min-log-number-to-keep" - return the minimum log number of the
    //      log files that should be kept.
    static const std::string kMinLogNumberToKeep;

    //  "rocksdb.min-obsolete-sst-number-to-keep" - return a lower bound on
    //      the file numbers of SST files that in-progress operations might
    //      still be writing. RocksDB does not delete unrecognized SST files in
    //      the DB directories at or above this number. It might also keep such
    //      files below this number for a while, e.g. while event listener
    //      callbacks run. This number does not delay deleting SST files that
    //      became obsolete after being part of the DB. The max value of
    //      `uint64_t` will be returned if no such operation is in progress.
    static const std::string kMinObsoleteSstNumberToKeep;

    //  "rocksdb.total-sst-files-size" - returns total size (bytes) of all SST
    //      files belonging to any of the CF's versions.
    //  WARNING: may slow down online queries if there are too many files.
    static const std::string kTotalSstFilesSize;

    //  "rocksdb.live-sst-files-size" - returns total size (bytes) of all SST
    //      files belong to the CF's current version.
    static const std::string kLiveSstFilesSize;

    //  "rocksdb.obsolete-sst-files-size" - returns total size (bytes) of all
    //      SST files that became obsolete but have not yet been deleted or
    //      scheduled for deletion. SST files can end up in this state when
    //      using `DisableFileDeletions()`, for example.
    //
    //      N.B. Unlike the other "*SstFilesSize" properties, this property
    //      includes SST files that originated in any of the DB's CFs.
    static const std::string kObsoleteSstFilesSize;

    // "rocksdb.live_sst_files_size_at_temperature" - returns total size (bytes)
    //      of SST files at all certain file temperature
    static const std::string kLiveSstFilesSizeAtTemperature;

    //  "rocksdb.base-level" - returns number of level to which L0 data will be
    //      compacted.
    static const std::string kBaseLevel;

    //  "rocksdb.estimate-pending-compaction-bytes" - returns estimated total
    //      number of bytes compaction needs to rewrite to get all levels down
    //      to under target size. Not valid for other compactions than level-
    //      based.
    static const std::string kEstimatePendingCompactionBytes;

    //  "rocksdb.aggregated-table-properties" - returns a string or map
    //      representation of the aggregated table properties of the target
    //      column family. Only properties that make sense for aggregation
    //      are included.
    static const std::string kAggregatedTableProperties;

    //  "rocksdb.aggregated-table-properties-at-level<N>", same as the previous
    //      one but only returns the aggregated table properties of the
    //      specified level "N" at the target column family.
    static const std::string kAggregatedTablePropertiesAtLevel;

    //  "rocksdb.actual-delayed-write-rate" - returns the current actual delayed
    //      write rate. 0 means no delay.
    static const std::string kActualDelayedWriteRate;

    //  "rocksdb.is-write-stopped" - Return 1 if write has been stopped.
    static const std::string kIsWriteStopped;

    //  "rocksdb.secondary-has-missing-files" - for a secondary or follower
    //      instance, returns 1 while catch-up cannot build a Version of the
    //      newest MANIFEST state of a column family that the instance opened,
    //      because a table or blob file of that state is missing or failed
    //      verification. TryCatchUpWithPrimary() returns OK in that case, and
    //      the column family keeps serving an older Version. Otherwise, and
    //      for other instances, returns 0.
    //      A value of 0 does not prove that the instance is caught up. These
    //      files do not count: files of column families that the instance did
    //      not open, files listed at open with `open_files_async`, and, with
    //      `verify_sst_unique_id_in_manifest` = false, a table file of the
    //      right size that fails to open.
    //      A blob file that the newest state no longer keeps does not count.
    //      After a repair with `best_efforts_blob_db_repair`, such a missing
    //      blob file can still count until the primary starts a new MANIFEST,
    //      if no table file links it and it still holds live values (for
    //      example after DeleteFilesInRange()).
    static const std::string kSecondaryHasMissingFiles;

    //  "rocksdb.estimate-oldest-key-time" - returns an estimation of
    //      oldest key timestamp in the DB. Currently only available for
    //      FIFO compaction with
    //      compaction_options_fifo.allow_compaction = false.
    static const std::string kEstimateOldestKeyTime;

    //  "rocksdb.block-cache-capacity" - returns block cache capacity.
    static const std::string kBlockCacheCapacity;

    //  "rocksdb.block-cache-usage" - returns the memory size for the entries
    //      residing in block cache.
    static const std::string kBlockCacheUsage;

    // "rocksdb.block-cache-pinned-usage" - returns the memory size for the
    //      entries being pinned.
    static const std::string kBlockCachePinnedUsage;

    // "rocksdb.options-statistics" - returns multi-line string
    //      of options.statistics
    static const std::string kOptionsStatistics;

    // "rocksdb.num-blob-files" - returns number of blob files in the current
    //      version.
    static const std::string kNumBlobFiles;

    // "rocksdb.blob-stats" - return the total number and size of all blob
    //      files, and total amount of garbage (bytes) in the blob files in
    //      the current version.
    static const std::string kBlobStats;

    // "rocksdb.total-blob-file-size" - returns the total size of all blob
    //      files over all versions.
    static const std::string kTotalBlobFileSize;

    // "rocksdb.live-blob-file-size" - returns the total size of all blob
    //      files in the current version.
    static const std::string kLiveBlobFileSize;

    // "rocksdb.live-blob-file-garbage-size" - returns the total amount of
    // garbage in the blob files in the current version.
    static const std::string kLiveBlobFileGarbageSize;

    //  "rocksdb.blob-cache-capacity" - returns blob cache capacity.
    static const std::string kBlobCacheCapacity;

    //  "rocksdb.blob-cache-usage" - returns the memory size for the entries
    //      residing in blob cache.
    static const std::string kBlobCacheUsage;

    // "rocksdb.blob-cache-pinned-usage" - returns the memory size for the
    //      entries being pinned in blob cache.
    static const std::string kBlobCachePinnedUsage;
  };

  // DB implementations export properties about their state via this method.
  // If "property" is a valid "string" property understood by this DB
  // implementation (see Properties struct above for valid options) and the DB
  // is able to get and fill "*value" with its current value, then return true.
  // In all the other cases (e.g, "property" is an invalid "string" property, IO
  // errors ..), it returns false.
  virtual bool GetProperty(ColumnFamilyHandle* column_family,
                           const Slice& property, std::string* value) = 0;
  virtual bool GetProperty(const Slice& property, std::string* value) {
    return GetProperty(DefaultColumnFamily(), property, value);
  }

  // Like GetProperty but for valid "map" properties. (Some properties can be
  // accessed as either "string" properties or "map" properties.)
  virtual bool GetMapProperty(ColumnFamilyHandle* column_family,
                              const Slice& property,
                              std::map<std::string, std::string>* value) = 0;
  virtual bool GetMapProperty(const Slice& property,
                              std::map<std::string, std::string>* value) {
    return GetMapProperty(DefaultColumnFamily(), property, value);
  }

  // Similar to GetProperty(), but only works for a subset of properties whose
  // return value is an integer. Return the value by integer. Supported
  // properties:
  //  "rocksdb.num-immutable-mem-table"
  //  "rocksdb.mem-table-flush-pending"
  //  "rocksdb.compaction-pending"
  //  "rocksdb.background-errors"
  //  "rocksdb.cur-size-active-mem-table"
  //  "rocksdb.cur-size-all-mem-tables"
  //  "rocksdb.size-all-mem-tables"
  //  "rocksdb.num-entries-active-mem-table"
  //  "rocksdb.num-entries-imm-mem-tables"
  //  "rocksdb.num-deletes-active-mem-table"
  //  "rocksdb.num-deletes-imm-mem-tables"
  //  "rocksdb.estimate-num-keys"
  //  "rocksdb.estimate-table-readers-mem"
  //  "rocksdb.is-file-deletions-enabled"
  //  "rocksdb.num-snapshots"
  //  "rocksdb.oldest-snapshot-time"
  //  "rocksdb.num-live-versions"
  //  "rocksdb.current-super-version-number"
  //  "rocksdb.estimate-live-data-size"
  //  "rocksdb.min-log-number-to-keep"
  //  "rocksdb.min-obsolete-sst-number-to-keep"
  //  "rocksdb.total-sst-files-size"
  //  "rocksdb.live-sst-files-size"
  //  "rocksdb.obsolete-sst-files-size"
  //  "rocksdb.base-level"
  //  "rocksdb.estimate-pending-compaction-bytes"
  //  "rocksdb.num-running-compactions"
  //  "rocksdb.num-running-remote-compactions"
  //  "rocksdb.num-remote-compaction-pool-threads"
  //  "rocksdb.num-running-bottom-compactions"
  //  "rocksdb.num-running-flushes"
  //  "rocksdb.num-unscheduled-compactions"
  //  "rocksdb.actual-delayed-write-rate"
  //  "rocksdb.is-write-stopped"
  //  "rocksdb.estimate-oldest-key-time"
  //  "rocksdb.block-cache-capacity"
  //  "rocksdb.block-cache-usage"
  //  "rocksdb.block-cache-pinned-usage"
  //
  //  Properties dedicated for BlobDB:
  //  "rocksdb.num-blob-files"
  //  "rocksdb.total-blob-file-size"
  //  "rocksdb.live-blob-file-size"
  //  "rocksdb.blob-cache-capacity"
  //  "rocksdb.blob-cache-usage"
  //  "rocksdb.blob-cache-pinned-usage"
  virtual bool GetIntProperty(ColumnFamilyHandle* column_family,
                              const Slice& property, uint64_t* value) = 0;
  virtual bool GetIntProperty(const Slice& property, uint64_t* value) {
    return GetIntProperty(DefaultColumnFamily(), property, value);
  }

  // Reset internal stats for DB and all column families.
  // Note this doesn't reset options.statistics as it is not owned by
  // DB.
  virtual Status ResetStats() {
    return Status::NotSupported("Not implemented");
  }

  // Same as GetIntProperty(), but this one returns the aggregated int
  // property from all column families.
  virtual bool GetAggregatedIntProperty(const Slice& property,
                                        uint64_t* value) = 0;

  // Flags for DB::GetSizeApproximation that specify whether memtable
  // stats should be included, or file stats approximation or both
  enum class SizeApproximationFlags : uint8_t {
    NONE = 0,
    INCLUDE_MEMTABLES = 1 << 0,
    INCLUDE_FILES = 1 << 1,
    INCLUDE_BLOB_FILES = 1 << 2
  };

  // For each i in [0,n-1], store in "sizes[i]", the approximate
  // file system space used by keys in "[range[i].start .. range[i].limit)"
  // in a single column family.
  //
  // Note that the returned sizes measure file system space usage, so
  // if the user data compresses by a factor of ten, the returned
  // sizes will be one-tenth the size of the corresponding user data size.
  virtual Status GetApproximateSizes(const SizeApproximationOptions& options,
                                     ColumnFamilyHandle* column_family,
                                     const Range* ranges, int n,
                                     uint64_t* sizes) = 0;

  // Simpler versions of the GetApproximateSizes() method above.
  // The include_flags argument must of type DB::SizeApproximationFlags
  // and can not be NONE.
  virtual Status GetApproximateSizes(ColumnFamilyHandle* column_family,
                                     const Range* ranges, int n,
                                     uint64_t* sizes,
                                     SizeApproximationFlags include_flags =
                                         SizeApproximationFlags::INCLUDE_FILES);

  virtual Status GetApproximateSizes(
      const Range* ranges, int n, uint64_t* sizes,
      SizeApproximationFlags include_flags =
          SizeApproximationFlags::INCLUDE_FILES) {
    return GetApproximateSizes(DefaultColumnFamily(), ranges, n, sizes,
                               include_flags);
  }

  // The method is similar to GetApproximateSizes, except it
  // returns approximate number of records in memtables.
  virtual void GetApproximateMemTableStats(ColumnFamilyHandle* column_family,
                                           const Range& range,
                                           uint64_t* const count,
                                           uint64_t* const size) = 0;
  virtual void GetApproximateMemTableStats(const Range& range,
                                           uint64_t* const count,
                                           uint64_t* const size) {
    GetApproximateMemTableStats(DefaultColumnFamily(), range, count, size);
  }

  // Compact the underlying storage for the key range [*begin,*end].
  // The actual compaction interval might be superset of [*begin, *end].
  // In particular, deleted and overwritten versions are discarded,
  // and the data is rearranged to reduce the cost of operations
  // needed to access the data.  This operation should typically only
  // be invoked by users who understand the underlying implementation.
  // This call blocks until the operation completes successfully, fails,
  // or is aborted (Status::Incomplete). See DisableManualCompaction.
  //
  // begin==nullptr is treated as a key before all keys in the database.
  // end==nullptr is treated as a key after all keys in the database.
  // Therefore the following call will compact the entire database:
  //    db->CompactRange(options, nullptr, nullptr);
  // Note that after the entire database is compacted, all data are pushed
  // down to the last level containing any data. If the total data size after
  // compaction is reduced, that level might not be appropriate for hosting all
  // the files. In this case, client could set options.change_level to true, to
  // move the files back to the minimum level capable of holding the data set
  // or a given level (specified by non-negative options.target_level).
  //
  // For FIFO compaction, this will trigger a compaction (if available)
  // based on CompactionOptionsFIFO.
  //
  // In case of user-defined timestamp, if enabled, `begin` and `end` should
  // not contain timestamp.
  virtual Status CompactRange(const CompactRangeOptions& options,
                              ColumnFamilyHandle* column_family,
                              const Slice* begin, const Slice* end) = 0;
  virtual Status CompactRange(const CompactRangeOptions& options,
                              const Slice* begin, const Slice* end) {
    return CompactRange(options, DefaultColumnFamily(), begin, end);
  }

  // Dynamically change column family options or table factory options in a
  // running DB, for the specified column family. Only options internally
  // marked as "mutable" can be changed. Options not listed in `opts_map` will
  // keep their current values. See GetColumnFamilyOptionsFromMap() in
  // convenience.h for the details of `opts_map`. Not supported in LITE mode.
  //
  // USABILITY NOTE: SetOptions is intended only for expert users, and does
  // not apply the same sanitization to options as the standard DB::Open code
  // path does. Use with caution.
  //
  // RELIABILITY & PERFORMANCE NOTE: SetOptions is not fully stress-tested for
  // reliability, and this is a slow call because a new OPTIONS file is
  // serialized and persisted for each call. Use only infrequently. As with
  // SetDBOptions, a valid call that changes no option value returns OK without
  // doing anything. This does not apply to a call that sets an object option
  // such as table_factory or one of its fields. It also does not apply after
  // an options or column family update fails part way or fails to write the
  // OPTIONS file. Then SetOptions applies in full, and SetDBOptions writes the
  // OPTIONS file even if no option value changes.
  //
  // EXAMPLES:
  //  s = db->SetOptions(cfh, {{"ttl", "36000"}});
  //  s = db->SetOptions(cfh, {{"block_based_table_factory",
  //                            "{prepopulate_block_cache=kDisable;}"}});
  virtual Status SetOptions(
      ColumnFamilyHandle* column_family,
      const std::unordered_map<std::string, std::string>& opts_map) {
    return SetOptions(std::vector<ColumnFamilyHandle*>{column_family},
                      opts_map);
  }
  // Shortcut for SetOptions on the default column family handle.
  virtual Status SetOptions(
      const std::unordered_map<std::string, std::string>& new_options) {
    return SetOptions(DefaultColumnFamily(), new_options);
  }
  // Shortcut where you want to apply the same options to multiple column
  // families. Beneficial for avoiding reserialization of OPTIONS file.
  virtual Status SetOptions(
      const std::vector<ColumnFamilyHandle*>& column_families,
      const std::unordered_map<std::string, std::string>& opts_map) {
    std::unordered_map<ColumnFamilyHandle*,
                       std::unordered_map<std::string, std::string>>
        column_families_opts_map;
    column_families_opts_map.reserve(column_families.size());
    for (auto* cf : column_families) {
      column_families_opts_map[cf] = opts_map;
    }
    return SetOptions(column_families_opts_map);
  }
  // SetOptions with potentially different options per column family. It is
  // typically better to batch all option changes together as the OPTIONS file
  // is written to once per SetOptions call.
  virtual Status SetOptions(
      const std::unordered_map<ColumnFamilyHandle*,
                               std::unordered_map<std::string, std::string>>&
      /*column_families_opts_map*/) {
    return Status::NotSupported("Not implemented");
  }

  // Like SetOptions but for DBOptions, including the same caveats for
  // usability, reliability, and performance. See GetDBOptionsFromMap() (and
  // GetColumnFamilyOptionsFromMap()) in convenience.h for details on
  // `opts_map`. Note supported in LITE mode.
  //
  // EXAMPLES:
  //  s = db->SetDBOptions({{"max_subcompactions", "2"}});
  //  s = db->SetDBOptions({{"stats_dump_period_sec", "0"},
  //                        {"stats_persist_period_sec", "0"}});
  virtual Status SetDBOptions(
      const std::unordered_map<std::string, std::string>& new_options) = 0;

  // CompactFiles() inputs a list of files specified by file numbers and
  // compacts them to the specified level. A small difference compared to
  // CompactRange() is that CompactFiles() performs the compaction job
  // using the CURRENT thread, so is not considered a "background" job.
  // It reports the compaction to EventListener::OnCompactFilesCompleted(),
  // not OnCompactionCompleted().
  //
  // @see GetDataBaseMetaData
  // @see GetColumnFamilyMetaData
  virtual Status CompactFiles(
      const CompactionOptions& compact_options,
      ColumnFamilyHandle* column_family,
      const std::vector<std::string>& input_file_names, const int output_level,
      const int output_path_id = -1,
      std::vector<std::string>* const output_file_names = nullptr,
      CompactionJobInfo* compaction_job_info = nullptr) = 0;

  virtual Status CompactFiles(
      const CompactionOptions& compact_options,
      const std::vector<std::string>& input_file_names, const int output_level,
      const int output_path_id = -1,
      std::vector<std::string>* const output_file_names = nullptr,
      CompactionJobInfo* compaction_job_info = nullptr) {
    return CompactFiles(compact_options, DefaultColumnFamily(),
                        input_file_names, output_level, output_path_id,
                        output_file_names, compaction_job_info);
  }

  // This function will wait until all currently running background processes
  // finish. After it returns, no background process will be run until
  // ContinueBackgroundWork is called, once for each preceding OK-returning
  // call to PauseBackgroundWork.
  virtual Status PauseBackgroundWork() = 0;
  virtual Status ContinueBackgroundWork() = 0;

  // This function will enable automatic compactions for the given column
  // families if they were previously disabled. The function will first set the
  // disable_auto_compactions option for each column family to 'false', after
  // which it will schedule a flush/compaction.
  //
  // NOTE: Setting disable_auto_compactions to 'false' through SetOptions() API
  // does NOT schedule a flush/compaction afterwards, and only changes the
  // parameter itself within the column family option.
  //
  virtual Status EnableAutoCompaction(
      const std::vector<ColumnFamilyHandle*>& column_family_handles) = 0;

  // After this function call, CompactRange() or CompactFiles() will not
  // run compactions and fail. Calling this function will tell outstanding
  // manual compactions to abort and will wait for them to finish or abort
  // before returning.
  virtual void DisableManualCompaction() = 0;
  // Re-enable CompactRange() and ComapctFiles() that are disabled by
  // DisableManualCompaction(). This function must be called as many times
  // as DisableManualCompaction() has been called in order to re-enable
  // manual compactions, and must not be called more times than
  // DisableManualCompaction() has been called.
  virtual void EnableManualCompaction() = 0;

  // Abort all compaction work/jobs. This function will signal all
  // running compactions (both automatic and manual, background and foreground)
  // to abort and will wait for them to finish or abort before returning. After
  // this function returns, new compaction work will be aborted immediately
  // until ResumeAllCompactions() is called.
  //
  // The compaction abort is checked periodically (every 1000 keys processed),
  // so ongoing compactions should abort as well within a reasonable time.
  // This function blocks until all compactions have completed or aborted.
  //
  // Any output files from aborted compactions are automatically cleaned up,
  // ensuring no partial compaction results are installed, except for resumable
  // compaction.
  //
  // This function supports concurrent abort requests from multiple callers
  // without coordination between them. The call count is tracked, and
  // compactions only resume after the number of ResumeAllCompactions() calls
  // matches number of AbortAllCompactions() calls.
  //
  // Differences with other compaction control APIs:
  // - DisableManualCompaction(): Only pauses manual compactions, waits for
  //   them to finish naturally. AbortAllCompactions() actively cancels both
  //   automatic and manual compactions.
  // - PauseBackgroundWork(): Pauses all background work (flush + compaction),
  //   waits for work to finish naturally. AbortAllCompactions() only affects
  //   compactions and actively cancels them.
  //
  // Note: Compaction service (remote compaction) is not currently supported.
  // Aborted compactions return Status::Incomplete with subcode
  // kCompactionAborted.
  virtual void AbortAllCompactions() = 0;

  // Resume all compactions that were aborted by AbortAllCompactions().
  // This function must be called as many times as AbortAllCompactions()
  // has been called in order to resume compactions. This reference-counting
  // behavior ensures that if multiple callers independently request an
  // abort, compactions will not resume until all of them have called
  // ResumeAllCompactions().
  virtual void ResumeAllCompactions() = 0;

  // Abort compaction work for `column_family`. Running compactions for the
  // column family are signaled to abort, and new compactions for it are
  // rejected until ResumeCompactions() is called. Compactions for other column
  // families are unaffected. This function blocks until the column family's
  // running compactions complete or abort, or DB shutdown begins.
  // Unless DB shutdown has begun, `column_family` must be a live handle owned
  // by this DB.
  //
  // This is the per-column-family counterpart to AbortAllCompactions(). The
  // global and per-column-family abort counts compose: compaction resumes for
  // this column family only after matching ResumeAllCompactions() and
  // ResumeCompactions() calls clear both. Unlike DisableManualCompaction(),
  // this aborts automatic and manual compactions for the column family. Unlike
  // PauseBackgroundWork(), it does not pause flushes or work for other column
  // families.
  //
  // Calls are reference counted independently for each column family. The
  // caller must retain the live handle through all matching
  // ResumeCompactions() calls while the DB is live, even if the column family
  // is dropped in the meantime. Flushes and external-ingestion reservations
  // are unaffected. An already-running level refit is neither signaled nor
  // waited on; new CompactRange() calls are rejected at entry. Remote
  // compaction-service work is not actively aborted.
  // If DB shutdown has begun, this is a no-op and does not inspect
  // `column_family`.
  virtual void AbortCompactions(ColumnFamilyHandle* column_family) = 0;

  // Resume compactions for `column_family`. This must be called as many times
  // as AbortCompactions() for the same column family before work is
  // rescheduled. While the DB is live, `column_family` must be the live handle
  // passed to AbortCompactions(). Extra calls log a warning and otherwise have
  // no effect.
  // If DB shutdown has begun, this is a no-op and does not inspect
  // `column_family`.
  virtual void ResumeCompactions(ColumnFamilyHandle* column_family) = 0;

  // Wait for all flush and compactions jobs to finish. Jobs to wait include the
  // unscheduled (queued, but not scheduled yet). If the db is shutting down,
  // Status::ShutdownInProgress will be returned.
  //
  // Compaction work parked by AbortCompactions() remains pending. Without a
  // timeout, this function will not return until matching ResumeCompactions()
  // calls restore that work and it finishes, the column family is dropped, or
  // the DB starts shutting down.
  //
  // NOTE: This may also never return if there's sufficient ongoing writes that
  // keeps flush and compaction going without stopping. The user would have to
  // cease all the writes to DB to make this eventually return in a stable
  // state. The user may also use timeout option in WaitForCompactOptions to
  // make this stop waiting and return when timeout expires.
  virtual Status WaitForCompact(
      const WaitForCompactOptions& /* wait_for_compact_options */) = 0;

  // Number of levels used for this DB.
  virtual int NumberLevels(ColumnFamilyHandle* column_family) = 0;
  virtual int NumberLevels() { return NumberLevels(DefaultColumnFamily()); }

  // Number of files in level-0 that would stop writes.
  virtual int Level0StopWriteTrigger(ColumnFamilyHandle* column_family) = 0;
  virtual int Level0StopWriteTrigger() {
    return Level0StopWriteTrigger(DefaultColumnFamily());
  }

  // Get DB name -- the exact same name that was provided as an argument to
  // DB::Open()
  virtual const std::string& GetName() const = 0;

  // Get Env object from the DB
  virtual Env* GetEnv() const = 0;

  // A shortcut for GetEnv()->->GetFileSystem().get(), possibly cached for
  // efficiency.
  virtual FileSystem* GetFileSystem() const;

  // Get DB Options that we use.  During the process of opening the
  // column family, the options provided when calling DB::Open() or
  // DB::CreateColumnFamily() will have been "sanitized" and transformed
  // in an implementation-defined manner.
  virtual Options GetOptions(ColumnFamilyHandle* column_family) const = 0;
  virtual Options GetOptions() const {
    return GetOptions(DefaultColumnFamily());
  }

  virtual DBOptions GetDBOptions() const = 0;

  // Flush all memtable data.
  // Flush a single column family, even when atomic flush is enabled (in fence
  // mode, every column family; see DBOptions::fence_mode). To flush multiple
  // column families, use Flush(options, column_families).
  virtual Status Flush(const FlushOptions& options,
                       ColumnFamilyHandle* column_family) = 0;
  virtual Status Flush(const FlushOptions& options) {
    return Flush(options, DefaultColumnFamily());
  }
  // Flushes memtables of multiple column families.
  // If atomic flush is not enabled, Flush(options, column_families) is
  // equivalent to calling Flush(options, column_family) multiple times.
  // If atomic flush is enabled, Flush(options, column_families) will flush all
  // column families specified in 'column_families' up to the latest sequence
  // number at the time when flush is requested.
  // In fence mode, every column family is flushed.
  // Note that RocksDB 5.15 and earlier may not be able to open later versions
  // with atomic flush enabled.
  virtual Status Flush(
      const FlushOptions& options,
      const std::vector<ColumnFamilyHandle*>& column_families) = 0;

  // Seals the DB at the fence `token` (EXPERIMENTAL; see FenceToken). It makes
  // the mutable memtable of every non-empty column family immutable, remembers
  // that these memtables hold the records before this fence, and queues a flush
  // (FlushReason::kFence) of every memtable through this fence. The flush job
  // that persists the last memtable through this fence writes the token with
  // its SST files. If no memtable through this fence is left at the seal
  // (earlier flushes persisted all data up to it), the next flush job writes
  // the token alone. A newer seal, or a fence-step ingestion
  // (IngestExternalFileOptions::fence_token) with a newer token, that comes
  // before the token is written can replace it: then only the newer token is
  // written. An error recovery that retries flushes, a fence-step ingestion
  // with a newer token that fails before its MANIFEST write, or a Close(),
  // before that next job runs can skip the token of a fence with no memtable
  // through it left; GetLatestFence() then returns an older token until this
  // token or a later one is written. While the DB stays open, the next flush
  // job writes the skipped token, and when no flush job runs, the publish task
  // (DBOptions::fence_publish_interval_sec, unless it is 0) queues one. If no
  // column family has data to flush, Flush() returns at once and does not wait
  // for that next job. GetLatestFence() shows when the token is in the
  // MANIFEST. The application calls this after it writes the last record
  // before the fence and before it writes the first record after it.
  //
  // If a background error stops background work when a fence with data is
  // sealed, the flush request of the seal is dropped. If Resume() then clears
  // the error without a flush (a soft error on a DB with more than one data
  // path, where automatic recovery is off), the memtables of this fence and
  // its token wait for the next flush: the next seal, a full memtable,
  // Flush(), the write buffer manager or Close(). The publish task does not
  // queue that flush, because memtables through the fence are left. Without
  // fence mode, pending immutable memtables wait in the same way after such a
  // Resume().
  //
  // Requires DBOptions::fence_mode, except on a tail reader. A tail reader
  // (OpenAsTailReader()) does not use fence mode. On a tail reader, this call
  // seals the same way but schedules no flush, and `options.wait_for_install`
  // marks the seal after a bulk load (see SealAtFenceOptions).
  //
  // Returns:
  // - InvalidArgument if fence mode is off (except on a tail reader), if
  //   `options.wait_for_install` is true in fence mode, if `token.ordinal` is
  //   not larger than the ordinal of the previous fence (including the latest
  //   token in the MANIFEST at open), or if `token.payload` is 4 GiB or larger
  //   in fence mode. The MANIFEST record stores the payload size in 32 bits.
  // - NotSupported on a read-only or secondary DB in fence mode.
  // - Aborted if the calling thread holds LockWAL().
  // - The background error if the DB is stopped.
  virtual Status SealAtFence(const SealAtFenceOptions& /*options*/,
                             const FenceToken& /*token*/) {
    return Status::NotSupported("SealAtFence not implemented");
  }

  // Returns in `*token` the newest fence token in the MANIFEST (EXPERIMENTAL;
  // see FenceToken). All records before that fence are in SST files. Records
  // after it can be in SST files too, from flushes without a token (see
  // DBOptions::fence_mode). Returns NotFound if the MANIFEST has no token yet.
  // The first token comes from a fence flush after a seal (which can write the
  // token alone), or from a fence-step ingestion
  // (IngestExternalFileOptions::fence_token). Before a token exists, a flush
  // persists data without a token, so NotFound does not mean that nothing is
  // persisted. So that no record written after the open is persisted while the
  // MANIFEST holds no token, call SealAtFence() before the first write after
  // each open, until GetLatestFence() returns a token. On a secondary instance,
  // and on a read-only open with best_efforts_recovery, the token can be ahead
  // of the state that the instance shows. On a tail reader
  // (OpenAsTailReader()), it returns the token of the installed writer state,
  // which can be behind the writer's MANIFEST.
  virtual Status GetLatestFence(FenceToken* /*token*/) {
    return Status::NotSupported("GetLatestFence not implemented");
  }

  // When using the manual_wal_flush option, flushes RocksDB internal buffers
  // of WAL data to the file, so that the data can survive process crash or be
  // included in a Checkpoint or Backup. Without manual_wal_flush, there is no
  // such internal buffer. If sync is true, it calls SyncWAL() afterwards.
  virtual Status FlushWAL(bool /*sync*/) {
    return Status::NotSupported("FlushWAL not implemented");
  }

  virtual Status FlushWAL(const FlushWALOptions& /*options*/) {
    return Status::NotSupported("FlushWAL not implemented");
  }

  // Ensure all WAL writes have been synced to storage, so that (assuming OS
  // and hardware support) data will survive power loss. This function does
  // not imply FlushWAL, so `FlushWAL(true)` is recommended if using
  // manual_wal_flush=true. Currently only works if allow_mmap_writes = false
  // in Options.
  //
  // Note that Write() followed by SyncWAL() is not exactly the same as Write()
  // with sync=true: in the latter case the changes won't be visible until the
  // sync is done.
  virtual Status SyncWAL() = 0;

  // Freezes the logical state of the DB (by stopping writes), and if WAL is
  // enabled, ensures that state has been flushed to DB files (as in
  // FlushWAL()). This can be used for taking a Checkpoint at a known DB
  // state, though while the WAL is locked, flushes as part of CreateCheckpoint
  // and simiar are skipped. Other operations allowed on a "read only" DB should
  // work while frozen. Each LockWAL() call that returns OK must eventually be
  // followed by a corresponding call to UnlockWAL(). It is also expected that
  // UnlockWAL() is called on the same thread that called LockWAL(). Where
  // supported, non-OK status is generally only possible with some kind of
  // corruption or I/O error.
  virtual Status LockWAL() {
    return Status::NotSupported("LockWAL not implemented");
  }

  // Unfreeze the DB state from a successful LockWAL(). The write stop on the
  // database will be cleared when UnlockWAL() have been called for each
  // successful LockWAL(). Must be called from the same thread as LockWAL().
  virtual Status UnlockWAL() {
    return Status::NotSupported("UnlockWAL not implemented");
  }

  // The sequence number of the most recent transaction.
  virtual SequenceNumber GetLatestSequenceNumber() const = 0;

  // Increase the full_history_ts of column family. The new ts_low value should
  // be newer than current full_history_ts value.
  // If another thread updates full_history_ts_low concurrently to a higher
  // timestamp than the requested ts_low, a try again error will be returned.
  virtual Status IncreaseFullHistoryTsLow(ColumnFamilyHandle* column_family,
                                          std::string ts_low) = 0;

  // Get current full_history_ts value.
  virtual Status GetFullHistoryTsLow(ColumnFamilyHandle* column_family,
                                     std::string* ts_low) = 0;

  // EXPERIMENTAL
  // Get the newest timestamp of the column family. This is only for when the
  // column family enables user defined timestamp and when timestamps are not
  // persisted in SST files, a.k.a `persist_user_defined_timestamps=false`.
  // This checks the mutable memtable, the immutable memtable and the SST files,
  // and returns the first newest user defined timestamp found.
  // When user defined timestamp is not persisted in SST files, metadata in
  // MANIFEST tracks the most recently seen timestamp for SST files, so the
  // newest timestamp in SST files can be found.
  // OK status is returned if finding the newest timestamp succeeds, if
  // `newest_timestamp` is empty, it means the column family hasn't seen any
  // timestamp. The returned timestamp is encoded, util method `DecodeU64Ts` can
  // be used to decode it into uint64_t.
  // User-defined timestamp is required to be increasing per key, the return
  // value of this API would be most useful if the user-defined timestamp is
  // monotonically increasing across keys.
  virtual Status GetNewestUserDefinedTimestamp(
      ColumnFamilyHandle* column_family, std::string* newest_timestamp) = 0;

  // Suspend deleting obsolete files. Compactions will continue to occur,
  // but no obsolete files will be deleted. To resume file deletions, each
  // call to DisableFileDeletions() must be matched by a subsequent call to
  // EnableFileDeletions(). For more details, see EnableFileDeletions().
  virtual Status DisableFileDeletions() = 0;

  // Resume deleting obsolete files, following up on `DisableFileDeletions()`.
  //
  // File deletions disabling and enabling is not controlled by a binary flag,
  // instead it's represented as a counter to allow different callers to
  // independently disable file deletion. Disabling file deletion can be
  // critical for operations like making a backup. So the counter implementation
  // makes the file deletion disabled as long as there is one caller requesting
  // so, and only when every caller agrees to re-enable file deletion, it will
  // be enabled. Two threads can call this method concurrently without
  // synchronization -- i.e., file deletions will be enabled only after both
  // threads call EnableFileDeletions()
  virtual Status EnableFileDeletions() = 0;

  // Retrieves the creation time of the oldest file in the DB.
  // This API only works if max_open_files = -1, if it is not then
  // Status returned is Status::NotSupported()
  // The file creation time is set using the env provided to the DB.
  // If the DB was created from a very old release then its possible that
  // the SST files might not have file_creation_time property and even after
  // moving to a newer release its possible that some files never got compacted
  // and may not have file_creation_time property. In both the cases
  // file_creation_time is considered 0 which means this API will return
  // creation_time = 0 as there wouldn't be a timestamp lower than 0.
  //
  // NOTE: When the DB was opened with open_files_async = true, this API may
  // block to wait for background SST file loading to complete, but only when
  // necessary (i.e., when a file's manifest does not carry file_creation_time
  // and the value must come from the SST reader). Modern DBs return the real
  // value immediately. It is possible to have an incomplete result if the DB
  // is closed while files are still being opened in the background.
  virtual Status GetCreationTimeOfOldestFile(uint64_t* creation_time) = 0;

  // Sets *iter to a WalIterator over the WriteBatches recorded in the
  // write-ahead log, starting from the one whose sequence number range
  // [start_seq, end_seq] covers seq_number.
  //
  // Only writes that reached the WAL are returned. Writes made with
  // WriteOptions::disableWAL, sequence numbers consumed by
  // IngestExternalFile(), or sequence ranges reserved after a file-scoped WAL
  // write error can be absent and leave permanent holes in the sequence
  // numbers seen here. Set WAL_ttl_seconds and/or WAL_size_limit_MB large
  // enough to cover how far behind a consumer may fall, or the WAL will be
  // cleared before the consumer reads it.
  //
  // After successful live resumption from a supported file-scoped WAL write
  // error, and while that DB instance remains open, iteration stops with
  // Status::NotFound before the reserved sequence range. This remains true if
  // the error-returned record is physically complete: the recovered DB
  // abandoned that record, so returning it would make a WAL consumer diverge
  // from the DB. A caller can start a new iterator after the reserved range,
  // but must treat the intervening sequence numbers as a gap.
  //
  // Returns Status::NotSupported() for TransactionDB with the WritePrepared
  // or WriteUnprepared write policies.
  //
  // WARNING: if seq_number itself is no longer available, this positions at
  // the next available write-batch (start_seq > seq_number) and still returns
  // Status::OK -- data is skipped silently. Since recovering from a spent
  // iterator means calling this function again, that recovery is where data
  // loss can slip in unnoticed. Callers resuming a previous iterator should
  // check that the first batch continues from where that one stopped; see
  // WalIterator for details.
  //
  // Returns Status::OK if the iterator is valid.
  virtual Status GetUpdatesSince(SequenceNumber seq_number,
                                 std::unique_ptr<WalIterator>* iter,
                                 const WalIterator::ReadOptions& read_options =
                                     WalIterator::ReadOptions()) = 0;

  // Obtains a list of all live table (SST) files and how they fit into the
  // LSM-trees, such as column family, level, key range, etc.
  // This builds a de-normalized form of GetAllColumnFamilyMetaData().
  // For information about all files in a DB, use GetLiveFilesStorageInfo().
  virtual void GetLiveFilesMetaData(
      std::vector<LiveFileMetaData>* /*metadata*/) {}

  // Return a list of all table (SST) and blob files checksum info.
  // Note: This function might be of limited use because it cannot be
  // synchronized with other "live files" APIs. GetLiveFilesStorageInfo()
  // is recommended instead.
  virtual Status GetLiveFilesChecksumInfo(FileChecksumList* checksum_list) = 0;

  // Get information about all live files that make up a DB, for making
  // live copies (Checkpoint, backups, etc.) or other storage-related purposes.
  // If creating a live copy, use DisableFileDeletions() before and
  // EnableFileDeletions() after to prevent deletions.
  // Returns Corruption if a WAL file that the DB still needs is missing from
  // the WAL directory, because a copy would silently lack the writes in it.
  // For LSM-tree metadata, use Get*MetaData() functions instead.
  virtual Status GetLiveFilesStorageInfo(
      const LiveFilesStorageInfoOptions& opts,
      std::vector<LiveFileStorageInfo>* files) = 0;

  // Prepares a live DB-generated table file for use with IngestExternalFiles().
  // See `PreparedFileInfo` for details. The path must exactly match a live
  // table file owned by this DB. This may open the table file and populate this
  // DB's table cache if the table reader is not already cached.
  virtual Status GetPreparedFileInfoForExternalSstIngestion(
      const std::string& /*file_path*/,
      std::shared_ptr<const PreparedFileInfo>* /*file_info*/) = 0;

  // Obtains the LSM-tree meta data of the specified column family of the DB,
  // including metadata for each live table (SST) file in that column family.
  virtual void GetColumnFamilyMetaData(ColumnFamilyHandle* /*column_family*/,
                                       ColumnFamilyMetaData* /*metadata*/) {}

  // Obtains the LSM-tree meta data of the specified column family of the DB
  // with optional filtering by key range and level.
  virtual void GetColumnFamilyMetaData(
      ColumnFamilyHandle* /*column_family*/,
      const GetColumnFamilyMetaDataOptions& /*options*/,
      ColumnFamilyMetaData* /*metadata*/) {}

  // Get the metadata of the default column family.
  void GetColumnFamilyMetaData(ColumnFamilyMetaData* metadata) {
    GetColumnFamilyMetaData(DefaultColumnFamily(), metadata);
  }

  // Get the metadata of the default column family with optional filtering.
  void GetColumnFamilyMetaData(const GetColumnFamilyMetaDataOptions& options,
                               ColumnFamilyMetaData* metadata) {
    GetColumnFamilyMetaData(DefaultColumnFamily(), options, metadata);
  }

  // Obtains the LSM-tree meta data of all column families of the DB, including
  // metadata for each live table (SST) file and each blob file in the DB.
  virtual void GetAllColumnFamilyMetaData(
      std::vector<ColumnFamilyMetaData>* /*metadata*/) {}

  // Retrieve the list of all files in the database except WAL files. The files
  // are relative to the dbname (or db_paths/cf_paths), not absolute paths.
  // (Not recommended with db_paths/cf_paths because that information is not
  // returned.) Despite being relative paths, the file names begin with "/".
  // The valid size of the manifest file is returned in manifest_file_size.
  // The manifest file is an ever growing file, but only the portion specified
  // by manifest_file_size is valid for this snapshot. Setting flush_memtable
  // to true does Flush before recording the live files (unless DB is
  // read-only). Setting flush_memtable to false is useful when we don't want
  // to wait for flush which may have to wait for compaction to complete
  // taking an indeterminate time.
  //
  // NOTE: Although GetLiveFiles() followed by GetSortedWalFiles() can generate
  // a lossless backup, GetLiveFilesStorageInfo() is strongly recommended
  // instead, because it ensures a single consistent view of all files is
  // captured in one call.
  virtual Status GetLiveFiles(std::vector<std::string>&,
                              uint64_t* manifest_file_size,
                              bool flush_memtable = true) = 0;

  // Retrieve the sorted list of all wal files with earliest file first
  virtual Status GetSortedWalFiles(VectorWalPtr& files) = 0;

  // Retrieve information about the current wal file
  //
  // Note that the log might have rolled after this call in which case
  // the current_wal_file would not point to the current log file.
  //
  // Additionally, for the sake of optimization current_wal_file->StartSequence
  // would always be set to 0
  virtual Status GetCurrentWalFile(
      std::unique_ptr<WalFile>* current_wal_file) = 0;

  // IngestExternalFile() will load a list of external SST files (1) into the DB
  // Two primary modes are supported:
  // - Duplicate keys in the new files will overwrite exiting keys (default)
  // - Duplicate keys will be skipped (set ingest_behind=true)
  // In the first mode we will try to find the lowest possible level that
  // the file can fit in, and ingest the file into this level (2). A file that
  // have a key range that overlap with the memtable key range will require us
  // to Flush the memtable first before ingesting the file. If ingested files
  // have any overlap with each other, level and sequence number assignment
  // ensure later files overwrite earlier files.
  // In the second mode we will always ingest in the bottom most level (see
  // docs to IngestExternalFileOptions::ingest_behind).
  // For a column family that enables user-defined timestamps, ingesting
  // external SST files are supported with these limitations: 1) Ingested file's
  // user key (without timestamp) range should not overlap with the db's key
  // range. 2) When ingesting multiple external SST files, their key ranges
  // should not overlap with each other either. 3) Ingestion behind mode is not
  // supported. 4) When an ingested file contains point data and range deletion
  // for the same key, the point data currently overrides the range deletion
  // regardless which one has the higher user-defined timestamps.
  // For FIFO compaction, SST files will always be ingested into L0.
  //
  // (1) External SST files can be created using SstFileWriter
  // (2) We will try to ingest the files to the lowest possible level
  //     even if the file compression doesn't match the level compression
  // (3) If IngestExternalFileOptions->ingest_behind is set to true,
  //     we always ingest at the bottommost level, which should be reserved
  //     for this purpose (see ColumnFamilyOptions::cf_allow_ingest_behind).
  // (4) If IngestExternalFileOptions->fail_if_not_bottommost_level is set to
  //     true, then this method can return Status:TryAgain() indicating that
  //     the files cannot be ingested to the bottommost level, and it is the
  //     user's responsibility to clear the bottommost level in the overlapping
  //     range before re-attempting the ingestion.
  //
  // EXPERIMENTAL: the temperatures of the files after ingestion are currently
  // determined like this:
  // - If the ingested file is moved rather than copied, its temperature is
  //   inherited from the input file.
  // - If either ingest_behind or fail_if_not_bottommost_level is set to true,
  //   then the temperature is set to the CF's last_level_temperature.
  // - Otherwise, the temperature is set to the CF's default_write_temperature.
  // (Landing in the last level does not currently guarantee using
  // last_level_temperature - TODO)
  virtual Status IngestExternalFile(
      ColumnFamilyHandle* column_family,
      const std::vector<std::string>& external_files,
      const IngestExternalFileOptions& options) = 0;

  virtual Status IngestExternalFile(
      const std::vector<std::string>& external_files,
      const IngestExternalFileOptions& options) {
    return IngestExternalFile(DefaultColumnFamily(), external_files, options);
  }

  // IngestExternalFiles() will ingest files for multiple column families, and
  // record the result atomically to the MANIFEST.
  // If this function returns OK, all column families' ingestion must succeed.
  // If this function returns NOK, or the process crashes, then non-of the
  // files will be ingested into the database after recovery. Exception: in
  // fence mode (DBOptions::fence_mode), a fence-step ingestion whose commit
  // fails in its own MANIFEST I/O can still be in the database after the DB is
  // reopened, because its record may already be in the MANIFEST (see
  // IngestExternalFileOptions::fence_token).
  // Note that it is possible for application to observe a mixed state during
  // the execution of this function. If the user performs range scan over the
  // column families with iterators, iterator on one column family may return
  // ingested data, while iterator on other column family returns old data.
  // Users can use snapshot for a consistent view of data.
  // If your db ingests multiple SST files using this API, i.e. args.size()
  // > 1, then RocksDB 5.15 and earlier will not be able to open it.
  //
  // REQUIRES: each arg corresponds to a different column family: namely, for
  // 0 <= i < j < len(args), args[i].column_family != args[j].column_family.
  virtual Status IngestExternalFiles(
      const std::vector<IngestExternalFileArg>& args) = 0;

  // Two-phase external file ingestion. PrepareFileIngestion() performs all of
  // the work that does not require the DB mutex (validating the args, reserving
  // internal file numbers, reading each file's metadata, and
  // linking/copying/fsyncing the files into the DB), returning an opaque
  // FileIngestionHandle. DB::CommitFileIngestionHandle(s)() then commits the
  // external file into the DB.
  //
  // The main advantage here is that the application has more flexibility to
  // "Prepare" the file in advance, which makes the actual Commit phase much
  // shorter than a typical DB::IngestExternalFiles call.
  //
  // `args` has the same requirements as IngestExternalFiles(). On success
  // *handle holds the prepared ingestion; on failure *handle is reset and no DB
  // state is changed. PrepareFileIngestion() is safe to call concurrently with
  // other DB operations and from a background thread.
  virtual Status PrepareFileIngestion(
      const std::vector<IngestExternalFileArg>& args,
      std::unique_ptr<FileIngestionHandle>* handle) = 0;

  // Single-column-family convenience overload of PrepareFileIngestion().
  virtual Status PrepareFileIngestion(
      ColumnFamilyHandle* column_family,
      const std::vector<std::string>& external_files,
      const IngestExternalFileOptions& options,
      std::unique_ptr<FileIngestionHandle>* handle) {
    IngestExternalFileArg arg;
    arg.column_family = column_family;
    arg.external_files = external_files;
    arg.options = options;
    return PrepareFileIngestion({arg}, handle);
  }

  // Commits one or more prepared ingestions (from PrepareFileIngestion())
  // atomically: all of their files become visible together under a single DB
  // mutex acquisition and a single atomic MANIFEST write, or none do. Consumes
  // the handles. Multiple handles MAY target the same column family; that
  // column family's files are committed together as if all of them had been
  // passed to a single IngestExternalFiles() call, in the order the handles
  // appear in `handles` (so for overlapping keys a later handle's data wins).
  // Handles that target the same column family must have been prepared with the
  // same IngestExternalFileOptions. On failure all handles are rolled back,
  // except after a fence-mode commit that fails in its own MANIFEST I/O, which
  // keeps the files (see IngestExternalFileOptions::fence_token).
  virtual Status CommitFileIngestionHandles(
      std::vector<std::unique_ptr<FileIngestionHandle>> handles) = 0;

  // Single-handle convenience for CommitFileIngestionHandles().
  virtual Status CommitFileIngestionHandle(
      std::unique_ptr<FileIngestionHandle> handle) {
    std::vector<std::unique_ptr<FileIngestionHandle>> handles;
    handles.push_back(std::move(handle));
    return CommitFileIngestionHandles(std::move(handles));
  }

  // CreateColumnFamilyWithImport() will create a new column family with
  // column_family_name and import external SST files specified in `metadata`
  // into this column family.
  // (1) External SST files can be created using SstFileWriter.
  // (2) External SST files can be exported from a particular column family in
  //     an existing DB using Checkpoint::ExportColumnFamily. `metadata` should
  //     be the output from Checkpoint::ExportColumnFamily.
  // Option in import_options specifies whether the external files are copied or
  // moved (default is copy). When option specifies copy, managing files at
  // external_file_path is caller's responsibility. When option specifies a
  // move, the call makes a best effort to delete the specified files at
  // external_file_path on successful return, logging any failure to delete
  // rather than returning in Status. Files are not modified on any error
  // return, and a best effort is made to remove any newly-created files.
  // On error return, column family handle returned will be nullptr.
  // ColumnFamily will be present on successful return and will not be present
  // on error return. ColumnFamily may be present on any crash during this call.
  // Import never brings blob files, so it returns NotSupported if any file in
  // `metadata` references blob files (oldest_blob_file_number != 0). Importing
  // files without blob references into a column family with
  // `enable_blob_files` is allowed.
  virtual Status CreateColumnFamilyWithImport(
      const ColumnFamilyOptions& options, const std::string& column_family_name,
      const ImportColumnFamilyOptions& import_options,
      const ExportImportFilesMetaData& metadata, ColumnFamilyHandle** handle) {
    const std::vector<const ExportImportFilesMetaData*>& metadatas{&metadata};
    return CreateColumnFamilyWithImport(options, column_family_name,
                                        import_options, metadatas, handle);
  }

  // EXPERIMENTAL
  // Overload of the CreateColumnFamilyWithImport() that allows the caller to
  // pass a list of ExportImportFilesMetaData pointers to support creating
  // ColumnFamily by importing multiple ColumnFamilies.
  // It should be noticed that if the user keys of the imported column families
  // overlap with each other, an error will be returned.
  virtual Status CreateColumnFamilyWithImport(
      const ColumnFamilyOptions& options, const std::string& column_family_name,
      const ImportColumnFamilyOptions& import_options,
      const std::vector<const ExportImportFilesMetaData*>& metadatas,
      ColumnFamilyHandle** handle) = 0;

  // EXPERIMENTAL
  // ClipColumnFamily() will clip the entries in the CF according to the range
  // [begin_key, end_key). Returns OK on success, and a non-OK status on error.
  // Any entries outside this range will be completely deleted (including
  // tombstones).
  // The main difference between ClipColumnFamily(begin, end) and
  // DeleteRange(begin, end)
  // is that the former physically deletes all keys outside the range, but is
  // more heavyweight than the latter.
  // This feature is mainly used to ensure that there is no overlapping Key when
  // calling CreateColumnFamilyWithImport() to import multiple CFs.
  // Note that: concurrent updates cannot be performed during Clip.
  virtual Status ClipColumnFamily(ColumnFamilyHandle* column_family,
                                  const Slice& begin_key,
                                  const Slice& end_key) = 0;

  // Verify the checksums of files in db. Currently the whole-file checksum of
  // table files are checked.
  virtual Status VerifyFileChecksums(const ReadOptions& /*read_options*/) {
    return Status::NotSupported("File verification not supported");
  }

  // Verify the block checksums of files in db. The block checksums of table
  // files are checked.
  virtual Status VerifyChecksum(const ReadOptions& read_options) = 0;

  virtual Status VerifyChecksum() { return VerifyChecksum(ReadOptions()); }

  // Returns the unique ID which is read from IDENTITY file during the opening
  // of database by setting in the identity variable
  // Returns Status::OK if identity could be set properly
  virtual Status GetDbIdentity(std::string& identity) const = 0;

  // Return a unique identifier for each DB object that is opened
  // This DB session ID should be unique among all open DB instances on all
  // hosts, and should be unique among re-openings of the same or other DBs.
  // (Two open DBs have the same identity from other function GetDbIdentity when
  // one is physically copied from the other.)
  virtual Status GetDbSessionId(std::string& session_id) const = 0;

  // Returns default column family handle
  virtual ColumnFamilyHandle* DefaultColumnFamily() const = 0;

  virtual Status GetPropertiesOfAllTables(ColumnFamilyHandle* column_family,
                                          TablePropertiesCollection* props) = 0;
  virtual Status GetPropertiesOfAllTables(TablePropertiesCollection* props) {
    return GetPropertiesOfAllTables(DefaultColumnFamily(), props);
  }
  virtual Status GetPropertiesOfTablesInRange(
      ColumnFamilyHandle* column_family, const Range* range, std::size_t n,
      TablePropertiesCollection* props) = 0;

  // Get the table properties of files by level.
  virtual Status GetPropertiesOfTablesByLevel(
      ColumnFamilyHandle* column_family,
      std::vector<std::unique_ptr<TablePropertiesCollection>>*
          props_by_level) = 0;

  // Gets the table properties of the given SST files, reading only those
  // files. File numbers are unique across column families, so the files can be
  // in any column families. On success, (*props)[i] holds the properties of the
  // file numbered file_numbers[i], or nullptr if that file is not in the
  // current LSM tree of a column family that this DB instance opened and has
  // not dropped: for example, a compaction removed it after the caller learned
  // its number, or it is the output of a flush or compaction that has not been
  // installed yet. Returns the first error, after which *props is unspecified,
  // so one unreadable file fails the whole call (for example, on a secondary
  // instance, a file that the primary deleted).
  //
  // read_options.read_tier must be kReadAllTier and read_options.io_activity
  // kUnknown; other values return an error. With a bounded table cache
  // (max_open_files != -1), the properties of a file that is not in the table
  // cache are read from the file directly, without applying
  // read_options.rate_limiter_priority.
  //
  // Unlike GetPropertiesOfAllTables(), this lets a caller bound the work and
  // memory of each call by passing file numbers in batches. Each call also
  // has a fixed cost that grows with the number of column families, mostly
  // while holding the DB mutex.
  virtual Status GetPropertiesOfTables(
      const ReadOptions& /*read_options*/,
      const std::vector<uint64_t>& /*file_numbers*/,
      std::vector<std::shared_ptr<const TableProperties>>* /*props*/) {
    return Status::NotSupported("GetPropertiesOfTables() is not implemented.");
  }

  virtual Status SuggestCompactRange(ColumnFamilyHandle* /*column_family*/,
                                     const Slice* /*begin*/,
                                     const Slice* /*end*/) {
    return Status::NotSupported("SuggestCompactRange() is not implemented.");
  }

  // Trivially move L0 files to target level. Should not be called with another
  // PromoteL0() concurrently
  virtual Status PromoteL0(ColumnFamilyHandle* /*column_family*/,
                           int /*target_level*/) {
    return Status::NotSupported("PromoteL0() is not implemented.");
  }

  // Trace DB operations. Use EndTrace() to stop tracing.
  virtual Status StartTrace(const TraceOptions& /*options*/,
                            std::unique_ptr<TraceWriter>&& /*trace_writer*/) {
    return Status::NotSupported("StartTrace() is not implemented.");
  }

  virtual Status EndTrace() {
    return Status::NotSupported("EndTrace() is not implemented.");
  }

  // IO Tracing operations. Use EndIOTrace() to stop tracing.
  virtual Status StartIOTrace(const TraceOptions& /*options*/,
                              std::unique_ptr<TraceWriter>&& /*trace_writer*/) {
    return Status::NotSupported("StartIOTrace() is not implemented.");
  }

  virtual Status EndIOTrace() {
    return Status::NotSupported("EndIOTrace() is not implemented.");
  }

  // Trace block cache accesses. Use EndBlockCacheTrace() to stop tracing.
  virtual Status StartBlockCacheTrace(
      const TraceOptions& /*trace_options*/,
      std::unique_ptr<TraceWriter>&& /*trace_writer*/) {
    return Status::NotSupported("StartBlockCacheTrace() is not implemented.");
  }

  virtual Status StartBlockCacheTrace(
      const BlockCacheTraceOptions& /*options*/,
      std::unique_ptr<BlockCacheTraceWriter>&& /*trace_writer*/) {
    return Status::NotSupported("StartBlockCacheTrace() is not implemented.");
  }

  virtual Status EndBlockCacheTrace() {
    return Status::NotSupported("EndBlockCacheTrace() is not implemented.");
  }

  // Create a default trace replayer. `handles` are the column families that
  // read records (Get, MultiGet, iterator seek) may refer to. The default
  // column family is always included, so `handles` may be empty for a trace
  // of the default column family only. A read record on any other column
  // family fails with Status::Corruption(). Write records do not use
  // `handles`; they are applied to the column families named in the write
  // batch.
  virtual Status NewDefaultReplayer(
      const std::vector<ColumnFamilyHandle*>& /*handles*/,
      std::unique_ptr<TraceReader>&& /*reader*/,
      std::unique_ptr<Replayer>* /*replayer*/) {
    return Status::NotSupported("NewDefaultReplayer() is not implemented.");
  }

  // Needed for StackableDB
  virtual DB* GetRootDB() { return this; }

  // Given a window [start_time, end_time), setup a StatsHistoryIterator
  // to access stats history. Note the start_time and end_time are epoch
  // time measured in seconds, and end_time is an exclusive bound.
  virtual Status GetStatsHistory(
      uint64_t /*start_time*/, uint64_t /*end_time*/,
      std::unique_ptr<StatsHistoryIterator>* /*stats_iterator*/) {
    return Status::NotSupported("GetStatsHistory() is not implemented.");
  }

  // Make the secondary instance catch up with the primary by tailing and
  // replaying the MANIFEST and WAL of the primary.
  // Column families created by the primary after the secondary instance starts
  // will be ignored unless the secondary instance closes and restarts with the
  // newly created column families.
  // Column families that exist before secondary instance starts and dropped by
  // the primary afterwards will be marked as dropped. However, as long as the
  // secondary instance does not delete the corresponding column family
  // handles, the data of the column family is still accessible to the
  // secondary.
  // If the primary has flushed data that this instance cannot read, because the
  // flushed file is missing or unreadable for example, the memtables holding
  // that data are kept rather than dropped, so that reads do not lose it. That
  // memory, which is charged to `write_buffer_manager` when one is configured,
  // is reclaimed only once those files become readable or this instance is
  // reopened; `rocksdb.num-immutable-mem-table` reports how many memtables are
  // being held.
  // When a table or blob file of the newest MANIFEST state is missing or fails
  // verification, this call returns OK, and the column family keeps serving an
  // older Version. `rocksdb.secondary-has-missing-files` reports this state.
  // If a read of the MANIFEST fails, this call returns the error. The next
  // call opens the MANIFEST again and continues after the last record that
  // this instance applied. If that fails, the call returns the error, and the
  // call after it tries again.
  // If CURRENT names a MANIFEST of another DB (another DB ID), for example
  // after the primary DB is destroyed and created again at the same path, this
  // call returns Corruption. Reopen the instance to read the new DB.
  // Any other error persists: every later call returns it and reads no more of
  // the MANIFEST, until this instance is reopened. Examples are a corrupted
  // MANIFEST record and an I/O error while applying a record, such as from
  // opening a table file.
  virtual Status TryCatchUpWithPrimary() {
    return Status::NotSupported("Supported only by secondary instance");
  }

  // Returns the non-owning native coroutine interface, or nullptr when this DB
  // does not support it. The returned pointer must not outlive this DB.
  virtual CoroDB* GetCoroDB() { return nullptr; }

  // EXPERIMENTAL, subject to change.
  // Returns the same value as Get() and populates requested output metadata.
  // Newer-version tracking is supported for explicit-snapshot reads on the
  // primary DB implementation. Newer-version tracking is not supported with
  // kPersistedTier or by transaction reads that require a custom visibility
  // callback. Read-only and compacted DBs return false because their in-process
  // views are static. Secondary DBs and subclasses that do not implement
  // tracking return NotSupported for explicit-snapshot tracking requests.
  virtual Status GetWithMetadata(const ReadOptions& options,
                                 ColumnFamilyHandle* column_family,
                                 const Slice& key, PinnableSlice* value,
                                 OutputMetadata* output_metadata);

  // EXPERIMENTAL, subject to change.
  // GetEntity equivalent of GetWithMetadata(), with the same newer-version
  // semantics and support. Entity reads do not return timestamps: requesting a
  // timestamp returns NotSupported.
  virtual Status GetEntityWithMetadata(const ReadOptions& options,
                                       ColumnFamilyHandle* column_family,
                                       const Slice& key,
                                       PinnableWideColumns* columns,
                                       OutputMetadata* output_metadata);

  // EXPERIMENTAL, subject to change.
  // MultiGet equivalent of GetWithMetadata(). For each requested metadata
  // field, the corresponding output vector is resized to num_keys entries.
  virtual void MultiGetWithMetadata(const ReadOptions& options,
                                    const size_t num_keys,
                                    ColumnFamilyHandle* const* column_families,
                                    const Slice* keys, PinnableSlice* values,
                                    Status* statuses,
                                    MultiGetOutputMetadata* output_metadata,
                                    const bool sorted_input = false);

  // EXPERIMENTAL, subject to change.
  // MultiGetEntity equivalent of MultiGetWithMetadata(), with the same
  // newer-version semantics and support. Entity reads do not return
  // timestamps: requesting them returns NotSupported for every key. For each
  // requested metadata field, the corresponding output vector is resized to
  // num_keys entries.
  virtual void MultiGetEntityWithMetadata(
      const ReadOptions& options, size_t num_keys,
      ColumnFamilyHandle* const* column_families, const Slice* keys,
      PinnableWideColumns* results, Status* statuses,
      MultiGetOutputMetadata* output_metadata, bool sorted_input = false);

  // EXPERIMENTAL, subject to change.
  // Attribute-group MultiGetEntity equivalent of MultiGetWithMetadata(), with
  // the same newer-version semantics and support. For each requested metadata
  // field, the corresponding output vector is resized to the total number of
  // attribute groups across results[0..num_keys-1] in (key, attribute_group)
  // order. Entity reads do not return timestamps: requesting them sets
  // NotSupported on every attribute group.
  virtual void MultiGetEntityWithMetadata(
      const ReadOptions& options, size_t num_keys, const Slice* keys,
      PinnableAttributeGroups* results,
      MultiGetOutputMetadata* output_metadata);
};

struct WriteStallStatsMapKeys {
  static const std::string& TotalStops();
  static const std::string& TotalDelays();

  static const std::string& CFL0FileCountLimitDelaysWithOngoingCompaction();
  static const std::string& CFL0FileCountLimitStopsWithOngoingCompaction();

  // REQUIRES:
  // `cause` isn't any of these: `WriteStallCause::kNone`,
  // `WriteStallCause::kCFScopeWriteStallCauseEnumMax`,
  // `WriteStallCause::kDBScopeWriteStallCauseEnumMax`
  //
  // REQUIRES:
  // `condition` isn't any of these: `WriteStallCondition::kNormal`
  static std::string CauseConditionCount(WriteStallCause cause,
                                         WriteStallCondition condition);
};

// Overloaded operators for enum class SizeApproximationFlags.
inline DB::SizeApproximationFlags operator&(DB::SizeApproximationFlags lhs,
                                            DB::SizeApproximationFlags rhs) {
  return static_cast<DB::SizeApproximationFlags>(static_cast<uint8_t>(lhs) &
                                                 static_cast<uint8_t>(rhs));
}
inline DB::SizeApproximationFlags operator|(DB::SizeApproximationFlags lhs,
                                            DB::SizeApproximationFlags rhs) {
  return static_cast<DB::SizeApproximationFlags>(static_cast<uint8_t>(lhs) |
                                                 static_cast<uint8_t>(rhs));
}

inline Status DB::GetApproximateSizes(ColumnFamilyHandle* column_family,
                                      const Range* ranges, int n,
                                      uint64_t* sizes,
                                      SizeApproximationFlags include_flags) {
  SizeApproximationOptions options;
  using enum SizeApproximationFlags;  // Require C++20 support
  options.include_memtables = ((include_flags & INCLUDE_MEMTABLES) != NONE);
  options.include_files = ((include_flags & INCLUDE_FILES) != NONE);
  options.include_blob_files = ((include_flags & INCLUDE_BLOB_FILES) != NONE);
  return GetApproximateSizes(options, column_family, ranges, n, sizes);
}

// Destroy the contents of the specified database.
// Be very careful using this method.
Status DestroyDB(const std::string& name, const Options& options,
                 const std::vector<ColumnFamilyDescriptor>& column_families =
                     std::vector<ColumnFamilyDescriptor>());

// If a DB cannot be opened, you may attempt to call this method to
// resurrect as much of the contents of the database as possible.
// Some data may be lost, so be careful when calling this function
// on a database that contains important information.
//
// With this API, we will warn and skip data associated with column families not
// specified in column_families.
//
// @param column_families Descriptors for known column families
Status RepairDB(const std::string& dbname, const DBOptions& db_options,
                const std::vector<ColumnFamilyDescriptor>& column_families);

// @param unknown_cf_opts Options for column families encountered during the
//                        repair that were not specified in column_families.
Status RepairDB(const std::string& dbname, const DBOptions& db_options,
                const std::vector<ColumnFamilyDescriptor>& column_families,
                const ColumnFamilyOptions& unknown_cf_opts);

// @param options These options will be used for the database and for ALL column
//                families encountered during the repair
Status RepairDB(const std::string& dbname, const Options& options);

}  // namespace ROCKSDB_NAMESPACE
