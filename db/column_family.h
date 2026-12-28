//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cache/cache_reservation_manager.h"
#include "db/dbformat.h"
#include "db/memtable.h"
#include "db/memtable_list.h"
#include "db/seqno_to_time_mapping.h"
#include "db/snapshot_checker.h"
#include "db/table_cache.h"
#include "db/table_properties_collector.h"
#include "db/write_batch_internal.h"
#include "db/write_controller.h"
#include "monitoring/instrumented_mutex.h"
#include "options/cf_options.h"
#include "options/db_options.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/compaction_job_stats.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "rocksdb/write_buffer_manager.h"
#include "trace_replay/block_cache_tracer.h"
#include "trace_replay/io_tracer.h"
#include "trace_replay/trace_replay.h"
#include "util/atomic.h"
#include "util/cast_util.h"
#include "util/hash_containers.h"
#include "util/mutexlock.h"
#include "util/thread_local.h"

namespace ROCKSDB_NAMESPACE {

class Version;
class VersionSet;
class VersionStorageInfo;
class BlobReferenceCensus;
struct BlobReferenceCensusGarbage;
class MemTable;
class MemTableListVersion;
class CompactionPicker;
class Compaction;
class InternalKey;
class InternalStats;
class ColumnFamilyData;
class DBImpl;
class LogBuffer;
class InstrumentedMutex;
class InstrumentedMutexLock;
struct SuperVersionContext;
class BlobFileCache;
class BlobFilePartitionManager;
class BlobSource;
class FlushInitiator;

extern const double kIncSlowdownRatio;
// This file contains a list of data structures for managing column family
// level metadata.
//
// The basic relationships among classes declared here are illustrated as
// following:
//
//       +----------------------+    +----------------------+   +--------+
//   +---+ ColumnFamilyHandle 1 | +--+ ColumnFamilyHandle 2 |   | DBImpl |
//   |   +----------------------+ |  +----------------------+   +----+---+
//   | +--------------------------+                                  |
//   | |                               +-----------------------------+
//   | |                               |
//   | | +-----------------------------v-------------------------------+
//   | | |                                                             |
//   | | |                      ColumnFamilySet                        |
//   | | |                                                             |
//   | | +-------------+--------------------------+----------------+---+
//   | |               |                          |                |
//   | +-------------------------------------+    |                |
//   |                 |                     |    |                v
//   |   +-------------v-------------+ +-----v----v---------+
//   |   |                           | |                    |
//   |   |     ColumnFamilyData 1    | | ColumnFamilyData 2 |    ......
//   |   |                           | |                    |
//   +--->                           | |                    |
//       |                 +---------+ |                    |
//       |                 | MemTable| |                    |
//       |                 |  List   | |                    |
//       +--------+---+--+-+----+----+ +--------------------++
//                |   |  |      |
//                |   |  |      |
//                |   |  |      +-----------------------+
//                |   |  +-----------+                  |
//                v   +--------+     |                  |
//       +--------+--------+   |     |                  |
//       |                 |   |     |       +----------v----------+
// +---> |SuperVersion 1.a +----------------->                     |
//       |                 +------+  |       | MemTableListVersion |
//       +---+-------------+   |  |  |       |                     |
//           |                 |  |  |       +----+------------+---+
//           |      current    |  |  |            |            |
//           |   +-------------+  |  |mem         |            |
//           |   |                |  |            |            |
//         +-v---v-------+    +---v--v---+  +-----v----+  +----v-----+
//         |             |    |          |  |          |  |          |
//         | Version 1.a |    | memtable |  | memtable |  | memtable |
//         |             |    |   1.a    |  |   1.b    |  |   1.c    |
//         +-------------+    |          |  |          |  |          |
//                            +----------+  +----------+  +----------+
//
// DBImpl keeps a ColumnFamilySet, which references to all column families by
// pointing to respective ColumnFamilyData object of each column family.
// This is how DBImpl can list and operate on all the column families.
// ColumnFamilyHandle also points to ColumnFamilyData directly, so that
// when a user executes a query, it can directly find memtables and Version
// as well as SuperVersion to the column family, without going through
// ColumnFamilySet.
//
// ColumnFamilySet points to the latest view of the LSM-tree (list of memtables
// and SST files) indirectly, while ongoing operations may hold references
// to a current or an out-of-date SuperVersion, which in turn points to a
// point-in-time view of the LSM-tree. This guarantees the memtables and SST
// files being operated on will not go away, until the SuperVersion is
// unreferenced to 0 and destoryed.
//
// The following graph illustrates a possible referencing relationships:
//
// Column       +--------------+      current       +-----------+
// Family +---->+              +------------------->+           |
//  Data        | SuperVersion +----------+         | Version A |
//              |      3       |   imm    |         |           |
// Iter2 +----->+              |  +-------v------+  +-----------+
//              +-----+--------+  | MemtableList +----------------> Empty
//                    |           |   Version r  |  +-----------+
//                    |           +--------------+  |           |
//                    +------------------+   current| Version B |
//              +--------------+         |   +----->+           |
//              |              |         |   |      +-----+-----+
// Compaction +>+ SuperVersion +-------------+            ^
//    Job       |      2       +------+  |                |current
//              |              +----+ |  |     mem        |    +------------+
//              +--------------+    | |  +--------------------->            |
//                                  | +------------------------> MemTable a |
//                                  |          mem        |    |            |
//              +--------------+    |                     |    +------------+
//              |              +--------------------------+
//  Iter1 +-----> SuperVersion |    |                          +------------+
//              |      1       +------------------------------>+            |
//              |              +-+  |        mem               | MemTable b |
//              +--------------+ |  |                          |            |
//                               |  |    +--------------+      +-----^------+
//                               |  |imm | MemtableList |            |
//                               |  +--->+   Version s  +------------+
//                               |       +--------------+
//                               |       +--------------+
//                               |       | MemtableList |
//                               +------>+   Version t  +-------->  Empty
//                                 imm   +--------------+
//
// In this example, even if the current LSM-tree consists of Version A and
// memtable a, which is also referenced by SuperVersion, two older SuperVersion
// SuperVersion2 and Superversion1 still exist, and are referenced by a
// compaction job and an old iterator Iter1, respectively. SuperVersion2
// contains Version B, memtable a and memtable b; SuperVersion1 contains
// Version B and memtable b (mutable). As a result, Version B and memtable b
// are prevented from being destroyed or deleted.

// ColumnFamilyHandleImpl is the class that clients use to access different
// column families. It has non-trivial destructor, which gets called when client
// is done using the column family
class ColumnFamilyHandleImpl : public ColumnFamilyHandle {
 public:
  // create while holding the mutex
  ColumnFamilyHandleImpl(ColumnFamilyData* cfd, DBImpl* db,
                         InstrumentedMutex* mutex);
  // destroy without mutex
  ~ColumnFamilyHandleImpl() override;
  virtual ColumnFamilyData* cfd() const { return cfd_; }
  virtual DBImpl* db() const { return db_; }

  uint32_t GetID() const override;
  const std::string& GetName() const override;
  Status GetDescriptor(ColumnFamilyDescriptor* desc) override;
  const Comparator* GetComparator() const override;

 private:
  ColumnFamilyData* cfd_;
  DBImpl* db_;
  InstrumentedMutex* mutex_;
};

// Does not ref-count ColumnFamilyData
// We use this dummy ColumnFamilyHandleImpl because sometimes MemTableInserter
// calls DBImpl methods. When this happens, MemTableInserter need access to
// ColumnFamilyHandle (same as the client would need). In that case, we feed
// MemTableInserter dummy ColumnFamilyHandle and enable it to call DBImpl
// methods
class ColumnFamilyHandleInternal : public ColumnFamilyHandleImpl {
 public:
  ColumnFamilyHandleInternal()
      : ColumnFamilyHandleImpl(nullptr, nullptr, nullptr),
        internal_cfd_(nullptr) {}

  void SetCFD(ColumnFamilyData* _cfd) { internal_cfd_ = _cfd; }
  ColumnFamilyData* cfd() const override { return internal_cfd_; }

 private:
  ColumnFamilyData* internal_cfd_;
};

// holds references to memtable, all immutable memtables and version
struct SuperVersion {
  // Accessing members of this class is not thread-safe and requires external
  // synchronization (ie db mutex held or on write thread).
  ColumnFamilyData* cfd = nullptr;
  ReadOnlyMemTable* mem = nullptr;
  MemTableListVersion* imm = nullptr;
  Version* current = nullptr;
  // TODO: do we really need this in addition to what's in current Version?
  MutableCFOptions mutable_cf_options;
  // Version number of the current SuperVersion
  uint64_t version_number = 0;
  WriteStallCondition write_stall_condition = WriteStallCondition::kNormal;

  // True for a per-read view of a replaced Version, which lives as long as
  // the read or iterator that holds it (see
  // ColumnFamilyData::NewReplacedVersionView()). A view reads only the SST
  // and blob files of the old Version: its `mem` and `imm` are nullptr, and it
  // is the only SuperVersion with a null `mem`. So code that can get a view
  // must check this flag or a null `mem` before it uses them. An iterator
  // over a view gets no active memtable, and DBImpl never caches a view in
  // the thread-local slot. It sits here to use the padding after
  // write_stall_condition.
  bool is_replaced_version_view = false;

  // Each time `full_history_ts_low` collapses history, a new SuperVersion is
  // installed. This field tracks the effective `full_history_ts_low` for that
  // SuperVersion, to be used by read APIs for sanity checks. This field is
  // immutable once SuperVersion is installed. For column family that doesn't
  // enable UDT feature, this is an empty string.
  std::string full_history_ts_low;

  // An immutable snapshot of the DB's seqno to time mapping, usually shared
  // between SuperVersions.
  std::shared_ptr<const SeqnoToTimeMapping> seqno_to_time_mapping{nullptr};

  // For a view: the SuperVersion it was built from, on which the view holds a
  // reference. An iterator over the view refreshes to it when its column
  // family is dropped and has no installed SuperVersion left (see
  // ArenaWrappedDBIter::GetReferencedSuperVersionForRefresh()), as an
  // iterator does with its own SuperVersion.
  SuperVersion* view_base = nullptr;
  // Set by Cleanup() when the view held the last reference to view_base.
  // Deleted with the view, so its memtables are freed outside the DB mutex.
  SuperVersion* view_base_to_delete = nullptr;

  // should be called outside the mutex
  SuperVersion() = default;
  ~SuperVersion();
  SuperVersion* Ref();
  // If Unref() returns true, Cleanup() should be called with mutex held
  // before deleting this SuperVersion.
  bool Unref();

  // call these two methods with db mutex held
  // Cleanup unrefs mem, imm and current. Also, it stores all memtables
  // that needs to be deleted in to_delete vector. Unrefing those
  // objects needs to be done in the mutex
  void Cleanup();
  void Init(
      ColumnFamilyData* new_cfd, MemTable* new_mem,
      MemTableListVersion* new_imm, Version* new_current,
      std::shared_ptr<const SeqnoToTimeMapping> new_seqno_to_time_mapping);

  // Share the ownership of the seqno to time mapping object referred to in this
  // SuperVersion. To be used by the new SuperVersion to be installed after this
  // one if seqno to time mapping does not change in between these two
  // SuperVersions. Or to share the ownership of the mapping with a FlushJob.
  std::shared_ptr<const SeqnoToTimeMapping> ShareSeqnoToTimeMapping() {
    return seqno_to_time_mapping;
  }

  // Access the seqno to time mapping object in this SuperVersion.
  UnownedPtr<const SeqnoToTimeMapping> GetSeqnoToTimeMapping() const {
    return seqno_to_time_mapping.get();
  }

  // The value of dummy is not actually used. kSVInUse takes its address as a
  // mark in the thread local storage to indicate the SuperVersion is in use
  // by thread. This way, the value of kSVInUse is guaranteed to have no
  // conflict with SuperVersion object address and portable on different
  // platform.
  static int dummy;
  static void* const kSVInUse;
  static void* const kSVObsolete;

 private:
  std::atomic<uint32_t> refs;
  // We need to_delete because during Cleanup(), imm->Unref() returns
  // all memtables that we need to free through this vector. We then
  // delete all those memtables outside of mutex, during destruction
  autovector<ReadOnlyMemTable*> to_delete;
};

Status CheckCompressionSupported(const ColumnFamilyOptions& cf_options);

Status CheckConcurrentWritesSupported(const ColumnFamilyOptions& cf_options);

Status CheckCFPathsSupported(const DBOptions& db_options,
                             const ColumnFamilyOptions& cf_options);

// Returns the num_levels that SanitizeCfOptions() gives a CF with these
// options: at least one level, at least two for leveled compaction, and at
// least three for universal compaction with ingest behind. SanitizeCfOptions()
// calls it, so the two cannot disagree. Validation calls it on the raw options
// of DB::Open() and CreateColumnFamily(), so that it gives the same answer as
// later checks on the sanitized options. `db_allow_ingest_behind` is
// DBOptions::allow_ingest_behind.
int SanitizedNumLevels(const ColumnFamilyOptions& cf_options,
                       bool db_allow_ingest_behind);

// Checks that blob indirection supports the compaction style and the level
// count of a CF. When `has_blob_indirection` is true, returns NotSupported for
// kCompactionStyleFIFO and when `num_levels` is 1 (the definition explains
// why). `num_levels` is the sanitized level count (SanitizedNumLevels()).
// ColumnFamilyData::ValidateOptions() calls it for one CF.
Status CheckBlobIndirectionCompactionStyle(CompactionStyle style,
                                           int num_levels,
                                           bool has_blob_indirection);
// Runs the check above for each CF of an open request. Read-only and secondary
// opens call it, because they do not call ValidateOptions().
// `db_allow_ingest_behind` is DBOptions::allow_ingest_behind.
Status CheckBlobIndirectionCompactionStyle(
    bool db_allow_ingest_behind,
    const std::vector<ColumnFamilyDescriptor>& column_families);

ColumnFamilyOptions SanitizeCfOptions(const ImmutableDBOptions& db_options,
                                      bool read_only,
                                      const ColumnFamilyOptions& src);
// Wrap user defined table properties collector factories `from cf_options`
// into internal ones in internal_tbl_prop_coll_factories. Add a system internal
// one too.
void GetInternalTblPropCollFactory(
    const ImmutableCFOptions& ioptions,
    InternalTblPropCollFactories* internal_tbl_prop_coll_factories);

class ColumnFamilySet;

// This class keeps all the data that a column family needs.
// Most methods require DB mutex held, unless otherwise noted
class ColumnFamilyData {
 public:
  ~ColumnFamilyData();

  // thread-safe
  uint32_t GetID() const { return id_; }
  // thread-safe
  const std::string& GetName() const { return name_; }

  // Ref() can only be called from a context where the caller can guarantee
  // that ColumnFamilyData is alive (while holding a non-zero ref already,
  // holding a DB mutex, or as the leader in a write batch group).
  void Ref() { refs_.fetch_add(1); }

  // UnrefAndTryDelete() decreases the reference count and do free if needed,
  // return true if this is freed else false, UnrefAndTryDelete() can only
  // be called while holding a DB mutex, or during single-threaded recovery.
  bool UnrefAndTryDelete();

  // UnrefIfNotLastTwo() drops one reference and returns true if the count is
  // above 2. Otherwise it returns false and leaves the count unchanged, and
  // the caller must drop the reference with UnrefAndTryDelete() while holding
  // the DB mutex. The caller must hold a reference. It need not hold the DB
  // mutex.
  //
  // Why two: UnrefAndTryDelete() frees the SuperVersion or this object only
  // when it drops one of the last two references. From 2, if super_version_
  // is set, it drops its reference to the current SuperVersion. If that was
  // the SuperVersion's last reference, the SuperVersion cleanup drops the last
  // reference to this object and deletes it. From 1, it deletes this object.
  // This function never decrements from 2 or 1, so those decrements stay
  // under the DB mutex.
  //
  // While the column family is live (not dropped), the column family set and
  // the current SuperVersion each hold a reference, and so does each column
  // family handle. With the caller's reference, the count is then above 2. A
  // reference can be one of the last two only after the column family is
  // dropped and all its handles are destroyed.
  //
  // Memory order: a successful CAS uses release. The thread that later deletes
  // this object first does its own fetch_sub in UnrefAndTryDelete(), which is
  // seq_cst and so also an acquire. Every change to refs_ in between is a
  // read-modify-write, which continues the release sequence. So the caller's
  // earlier accesses to this object happen before its deletion. The first
  // load and a failed CAS can be relaxed: they only read the count to choose
  // the next CAS, and they write nothing. After them, the loop either retries
  // the CAS or returns false, and the caller then takes the DB mutex.
  bool UnrefIfNotLastTwo() {
    int old_refs = refs_.load(std::memory_order_relaxed);
    while (old_refs > 2) {
      if (refs_.compare_exchange_weak(old_refs, old_refs - 1,
                                      std::memory_order_release,
                                      std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  // SetDropped() can only be called under following conditions:
  // 1) Holding a DB mutex,
  // 2) from single-threaded write thread, AND
  // 3) from single-threaded VersionSet::LogAndApply()
  // After dropping column family no other operation on that column family
  // will be executed. All the files and memory will be, however, kept around
  // until client drops the column family handle. That way, client can still
  // access data from dropped column family.
  // Column family can be dropped and still alive. In that state:
  // *) Compaction and flush is not executed on the dropped column family.
  // *) Client can continue reading from column family. Writes will fail unless
  // WriteOptions::ignore_missing_column_families is true
  // When the dropped column family is unreferenced, then we:
  // *) Remove column family from the linked list maintained by ColumnFamilySet
  // *) delete all memory associated with that column family
  // *) delete all the files associated with that column family
  void SetDropped();
  bool IsDropped() const { return dropped_.load(std::memory_order_relaxed); }

  void SetFlushSkipReschedule();

  bool GetAndClearFlushSkipReschedule();

  // thread-safe
  int NumberLevels() const { return ioptions_.num_levels; }

  void SetLogNumber(uint64_t log_number) { log_number_ = log_number; }
  uint64_t GetLogNumber() const { return log_number_; }

  // thread-safe
  const FileOptions* soptions() const;
  const ImmutableOptions& ioptions() const { return ioptions_; }
  // REQUIRES: DB mutex held
  // This returns the MutableCFOptions used by current SuperVersion
  // You should use this API to reference MutableCFOptions most of the time.
  const MutableCFOptions& GetCurrentMutableCFOptions() const {
    return super_version_->mutable_cf_options;
  }
  // REQUIRES: DB mutex held
  // This returns the latest MutableCFOptions, which may be not in effect yet.
  const MutableCFOptions& GetLatestMutableCFOptions() const {
    return mutable_cf_options_;
  }

  // REQUIRES: DB mutex held
  // Build ColumnFamiliesOptions with immutable options and latest mutable
  // options.
  ColumnFamilyOptions GetLatestCFOptions() const;

  bool is_delete_range_supported() { return is_delete_range_supported_; }

  // False when the table factory cannot write tables, so the column family is
  // never compacted.
  bool is_table_builder_supported() const {
    return is_table_builder_supported_;
  }

  // Validate CF options against DB options
  static Status ValidateOptions(const DBOptions& db_options,
                                const ColumnFamilyOptions& cf_options);

  // Runs only when the DB is opened for writing (not read-only), after
  // MANIFEST recovery. If enable_blob_indirection is on or the CF has the
  // format fence, it checks that the compaction style is supported. If the CF
  // has the fence, it also checks that blob direct write is off and that the
  // table factory can write Block-Based Tables. REQUIRES: DB mutex held.
  Status ValidateBlobIndirectionOptionsAfterRecovery() const;

  // Test-only, not public API. Until the indirect blob GC stack is complete,
  // ValidateOptions rejects enable_blob_indirection unless a test allows it.
  static void TEST_SetAllowBlobIndirection(bool allow);

  // DBImpl::SetOptions() must change the options of all its column families or
  // none, so it changes them in two steps: prepare every column family, then
  // publish them all together. This is the prepare step. It applies
  // `options_map` on top of `*mutable_cf_options`, validates the result, and
  // stores the result back in `*mutable_cf_options`. It does not change the
  // options of this column family. REQUIRES: DB mutex held. The caller starts
  // `*mutable_cf_options` from a copy of the latest options of this column
  // family. It must make sure that no one changes those options before the
  // publish step. DBImpl::SetOptions() holds options_mutex_ for this.
  Status PrepareMutableCFOptions(
      const DBOptions& db_options,
      const std::unordered_map<std::string, std::string>& options_map,
      MutableCFOptions* mutable_cf_options) const;

  // The publish step: makes options from PrepareMutableCFOptions() the latest
  // options of this column family. LogAndApply() calls it for
  // DBImpl::SetOptions(). Readers see the new options only after
  // DBImpl::SetOptions() installs a new SuperVersion.
  // REQUIRES: DB mutex held.
  void PublishMutableCFOptions(const MutableCFOptions& mutable_cf_options);

  // REQUIRES: DB mutex held
  // Returns true if the column family is not dropped, and applying
  // `options_map` with PrepareMutableCFOptions() would succeed without changing
  // any option.
  // Can return false for a request that changes nothing, for example one that
  // sets a table factory field.
  bool SetOptionsIsNoOp(
      const DBOptions& db_options,
      const std::unordered_map<std::string, std::string>& options_map) const;

  InternalStats* internal_stats() { return internal_stats_.get(); }

  // The blob reference census of this CF (see db/blob/blob_reference_census.h).
  // It is null until the CF first needs it. Two paths create it, both through
  // GetOrCreateBlobReferenceCensus():
  // - a Version install (LogAndApply()) for a CF whose current Version has the
  //   per-CF format fence, or for a CF with enable_blob_indirection when the DB
  //   has the DB-global format fence after the install. Examples are the
  //   install that activates the format, and the SetOptions() call that turns
  //   the option on (it installs new Versions without a MANIFEST record). Both
  //   fences are described under "MANIFEST records" in
  //   db/blob/blob_relocation_manifest.h;
  // - census scheduling for a CF recovered from the MANIFEST with the format
  //   fence.
  // Once created, the census lives as long as the CFD.
  BlobReferenceCensus* blob_reference_census() {
    return blob_reference_census_.load(std::memory_order_acquire);
  }
  const BlobReferenceCensus* blob_reference_census() const {
    return blob_reference_census_.load(std::memory_order_acquire);
  }
  // The number of failed census builds in a row (see
  // blob_reference_census_failures_). REQUIRES: DB mutex held.
  uint32_t blob_reference_census_failures() const {
    return blob_reference_census_failures_;
  }
  // Indirect blob GC idle time: the DB clock time since which this column
  // family has had GC candidates and no GC job began, or 0. It measures
  // whether GC falls behind, so it counts only while the options let a GC job
  // run (IndirectBlobGcOptionsAllowJob()). While the options allow it, a census
  // publish with candidates while no GC job runs, and the end of a GC job that
  // leaves candidates, start it. A GC job start, a census publish without
  // candidates or with the options off, and a SetOptions() call that turns GC
  // off clear it.
  void NoteIndirectBlobGcCandidates(uint64_t now_micros) {
    uint64_t expected = 0;
    indirect_blob_gc_candidates_since_micros_.compare_exchange_strong(
        expected, now_micros, std::memory_order_relaxed);
  }
  void ClearIndirectBlobGcCandidates() {
    indirect_blob_gc_candidates_since_micros_.store(0,
                                                    std::memory_order_relaxed);
  }
  uint64_t IndirectBlobGcCandidatesSinceMicros() const {
    return indirect_blob_gc_candidates_since_micros_.load(
        std::memory_order_relaxed);
  }
  // True when the latest options let an indirect blob GC job run: blob files,
  // blob GC and blob indirection are on, and auto compactions are not disabled.
  // These are the option checks of NeedsCompaction(). The census can exist
  // while they are off, because it follows the Version format, not the
  // options. REQUIRES: DB mutex held.
  bool IndirectBlobGcOptionsAllowJob() const {
    return !mutable_cf_options_.disable_auto_compactions &&
           mutable_cf_options_.enable_blob_files &&
           mutable_cf_options_.enable_blob_garbage_collection &&
           mutable_cf_options_.enable_blob_indirection;
  }

  // REQUIRES: DB mutex held.
  BlobReferenceCensus* GetOrCreateBlobReferenceCensus();

  // REQUIRES: DB mutex held. The caller must destroy the returned state after
  // it releases the DB mutex.
  BlobReferenceCensusGarbage CancelBlobReferenceCensus();

  MemTableList* imm() { return &imm_; }
  MemTable* mem() { return mem_; }

  bool IsEmpty() {
    return mem()->GetFirstSequenceNumber() == 0 && imm()->NumNotFlushed() == 0;
  }

  Version* dummy_versions() { return dummy_versions_; }
  Version* current() { return current_; }  // REQUIRE: DB mutex held
  void SetCurrent(Version* _current);      // REQUIRE: DB mutex held
  uint64_t GetNumLiveVersions() const;     // REQUIRE: DB mutex held
  uint64_t GetTotalSstFilesSize() const;   // REQUIRE: DB mutex held
  uint64_t GetLiveSstFilesSize() const;    // REQUIRE: DB mutex held
  uint64_t GetTotalBlobFileSize() const;   // REQUIRE: DB mutex held
  // REQUIRE: DB mutex held
  void SetMemtable(MemTable* new_mem) {
    AssignMemtableID(new_mem);
    mem_ = new_mem;
    if (ioptions_.disallow_memtable_writes) {
      mem_->MarkImmutable();
    }
  }

  void AssignMemtableID(ReadOnlyMemTable* new_imm) {
    new_imm->SetID(++last_memtable_id_);
  }

  // calculate the oldest log needed for the durability of this column family
  uint64_t OldestLogToKeep();

  // See Memtable constructor for explanation of earliest_seq param.
  // `mutable_cf_options` might need to be a saved copy if calling this without
  // holding the DB mutex.
  MemTable* ConstructNewMemtable(const MutableCFOptions& mutable_cf_options,
                                 SequenceNumber earliest_seq);
  void CreateNewMemtable(SequenceNumber earliest_seq);

  TableCache* table_cache() const { return table_cache_.get(); }
  BlobFileCache* blob_file_cache() const { return blob_file_cache_.get(); }
  BlobSource* blob_source() const { return blob_source_.get(); }
  // Returns the write-path blob partition manager for this CF, or null if BDW
  // is disabled.
  BlobFilePartitionManager* blob_partition_manager() const {
    return blob_partition_manager_.get();
  }
  // Returns a shared ownership handle for cold paths that must keep the
  // manager alive beyond the lifetime of this ColumnFamilyData.
  std::shared_ptr<BlobFilePartitionManager> blob_partition_manager_handle()
      const {
    return blob_partition_manager_;
  }
  // Installs the write-path blob partition manager for this CF.
  void SetBlobPartitionManager(std::shared_ptr<BlobFilePartitionManager> mgr);

  // See documentation in compaction_picker.h
  // REQUIRES: DB mutex held
  bool NeedsCompaction() const;
  // REQUIRES: DB mutex held
  Compaction* PickCompaction(
      const MutableCFOptions& mutable_options,
      const MutableDBOptions& mutable_db_options,
      const std::vector<SequenceNumber>& existing_snapshots,
      const SnapshotChecker* snapshot_checker, LogBuffer* log_buffer,
      bool require_max_output_level = false);

  // Check if the passed range overlap with any running compactions.
  // REQUIRES: DB mutex held
  bool RangeOverlapWithCompaction(const Slice& smallest_user_key,
                                  const Slice& largest_user_key, int level,
                                  bool range_limit_exclusive) const;

  // Check if the passed ranges overlap with any unflushed memtables
  // (immutable or mutable).
  //
  // @param super_version A referenced SuperVersion that will be held for the
  //    duration of this function.
  //
  // Thread-safe
  Status RangesOverlapWithMemtables(const autovector<UserKeyRange>& ranges,
                                    SuperVersion* super_version,
                                    bool allow_data_in_errors, bool* overlap,
                                    bool range_limit_exclusive);

  // A flag to tell a manual compaction is to compact all levels together
  // instead of a specific level.
  static const int kCompactAllLevels;
  // A flag to tell a manual compaction's output is base level.
  static const int kCompactToBaseLevel;
  // REQUIRES: DB mutex held
  Compaction* CompactRange(const MutableCFOptions& mutable_cf_options,
                           const MutableDBOptions& mutable_db_options,
                           int input_level, int output_level,
                           const CompactRangeOptions& compact_range_options,
                           const InternalKey* begin, const InternalKey* end,
                           InternalKey** compaction_end, bool* manual_conflict,
                           uint64_t max_file_num_to_ignore,
                           const std::string& trim_ts);

  CompactionPicker* compaction_picker() { return compaction_picker_.get(); }
  // thread-safe
  const Comparator* user_comparator() const {
    return internal_comparator_.user_comparator();
  }
  // thread-safe
  const InternalKeyComparator& internal_comparator() const {
    return internal_comparator_;
  }

  const InternalTblPropCollFactories* internal_tbl_prop_coll_factories() const {
    return &internal_tbl_prop_coll_factories_;
  }

  SuperVersion* GetSuperVersion() { return super_version_; }
  // thread-safe
  // Return a already referenced SuperVersion to be used safely.
  SuperVersion* GetReferencedSuperVersion(DBImpl* db);
  // thread-safe
  // Get SuperVersion stored in thread local storage. If it does not exist,
  // get a reference from a current SuperVersion.
  SuperVersion* GetThreadLocalSuperVersion(DBImpl* db);
  // Try to return SuperVersion back to thread local storage. Return true on
  // success and false on failure. It fails when the thread local storage
  // contains anything other than SuperVersion::kSVInUse flag.
  bool ReturnThreadLocalSuperVersion(SuperVersion* sv);
  // thread-safe
  uint64_t GetSuperVersionNumber() const {
    return super_version_number_.load();
  }
  uint64_t GetSuperVersionNumberRelaxed() const {
    return super_version_number_.load(std::memory_order_relaxed);
  }

  // The number of the Version that installed the latest successful file
  // ingestion, or 0. See DBImpl::SuperVersionMissesIngestion().
  uint64_t GetLastIngestVersionNumber() const {
    return last_ingest_version_number_.LoadRelaxed();
  }

  // Called under the DB mutex by the ingestion, after LogAndApply() and before
  // the ingested sequence numbers are published.
  void SetLastIngestVersionNumber(uint64_t version_number) {
    if (last_ingest_version_number_.LoadRelaxed() < version_number) {
      last_ingest_version_number_.StoreRelaxed(version_number);
    }
  }

  // Replaced Versions: the read state of snapshots that predate a whole-CF
  // replacement.
  //
  // Background: DBImpl::TEST_ReplaceColumnFamilyFilesKeepHistory() replaces all
  // SST files of this column family in one VersionEdit. It first flushes the
  // memtables, so the Version just before the edit holds every write of this
  // column family below the cutoff. The cutoff is one new sequence number
  // that the replacement reserves; the files keep the base sequence number
  // assignment (see ExternalSstFileIngestionJob::Run()). A snapshot with a
  // sequence number below the cutoff must keep reading that old Version, so
  // the column family keeps one entry {cutoff, Version} per replacement. The
  // entry owns its own Version reference, separate from the references of
  // reads and iterators, which still pin SuperVersions.
  //
  // Routing: a read at snapshot sequence number S uses the entry with the
  // smallest cutoff above S, or the SuperVersion the read holds if there is
  // none.
  //
  // Lifecycle: an entry is added as pending before the MANIFEST write (for
  // transactions, see CommitFileIngestionHandles()). A failed MANIFEST write
  // removes it. After the new SuperVersion is installed, the entry is no
  // longer pending, and the drop pass removes it once no snapshot is in its
  // interval [previous cutoff, cutoff), also for a dropped column family. The
  // pass runs at the end of a replacement and at the next DB mutex holder that
  // processes snapshot releases (see
  // DBImpl::UpdateOldestSnapshotAndScheduleWork()). All entries are dropped at
  // DB close.
  //
  // Reads at a snapshot in the interval of a pending entry are also routed to
  // it. They would get the same data from their own SuperVersion, because the
  // replacement always leads its own MANIFEST write (see
  // VersionEdit::MarkLeadsManifestWrite()), so no SuperVersion with the new
  // files is installed before the cutoff is published. With the routing,
  // those reads can report newer versions (see GetImpl()).
  //
  // All functions below require the DB mutex, except MaxReplacedCutoff(),
  // ConflictCutoff() and MayReadReplacedVersion().

  // Adds a pending entry and takes a reference on `version`.
  void AddReplacedVersion(SequenceNumber cutoff, Version* version);

  // Removes the entry of a replacement that failed before it was published.
  void RemoveReplacedVersion(SequenceNumber cutoff);

  // Marks the entry as published after its SuperVersion is installed.
  void PublishReplacedVersion(SequenceNumber cutoff);

  // Drops every published entry with no snapshot in its interval.
  // `snapshots` is in ascending order.
  void DropUnusedReplacedVersions(const std::vector<SequenceNumber>& snapshots);

  // Drops all entries.
  void DropAllReplacedVersions();

  size_t NumReplacedVersions() const { return replaced_versions_.size(); }
  SequenceNumber MaxReplacedCutoff() const {
    return max_replaced_cutoff_.load(std::memory_order_acquire);
  }

  // The cutoff for the transaction conflict check (see
  // DBImpl::GetLatestSequenceForKey()): the larger of MaxReplacedCutoff() and
  // the cutoff of the last successful replacement. A drop does not lower it,
  // because an optimistic transaction without a snapshot holds no snapshot
  // that keeps the entry, but can still track a key below the cutoff.
  SequenceNumber ConflictCutoff() const {
    return conflict_cutoff_.load(std::memory_order_acquire);
  }

  // Returns a new read view of the old Version for a read at `read_seq`, or
  // nullptr if `read_seq` is at or above every cutoff. The view is a
  // SuperVersion that holds the old Version and no memtable (see
  // SuperVersion::is_replaced_version_view). It holds one reference. It is
  // freed like any SuperVersion reference outside the thread-local slot, and
  // must never be put in that slot.
  //
  // `base_sv` is a SuperVersion of this column family that the caller holds,
  // never a view. The view copies the options of `base_sv`, except the prefix
  // extractor, which comes from the replaced Version. It also copies the
  // seqno-to-time mapping and the number of `base_sv`, and holds a reference
  // on it (see SuperVersion::view_base).
  SuperVersion* NewReplacedVersionView(SequenceNumber read_seq,
                                       SuperVersion* base_sv);

  // This check takes no lock. Returns false if no entry can serve `read_seq`.
  bool MayReadReplacedVersion(SequenceNumber read_seq) const {
    return read_seq < max_replaced_cutoff_.load(std::memory_order_acquire);
  }

  // Only intended for use by DBImpl::InstallSuperVersion() and variants
  void InstallSuperVersion(SuperVersionContext* sv_context,
                           InstrumentedMutex* db_mutex,
                           std::optional<std::shared_ptr<SeqnoToTimeMapping>>
                               new_seqno_to_time_mapping = {});

  void ResetThreadLocalSuperVersions();

  // Protected by DB mutex
  void set_queued_for_flush(bool value) { queued_for_flush_ = value; }
  void set_queued_for_compaction(bool value) { queued_for_compaction_ = value; }
  bool queued_for_flush() { return queued_for_flush_; }
  bool queued_for_compaction() { return queued_for_compaction_; }

  int compaction_aborted() const {
    return compaction_aborted_.obj_.load(std::memory_order_acquire);
  }
  void inc_compaction_aborted(InstrumentedMutex* db_mutex) {
    db_mutex->AssertHeld();
    compaction_aborted_.obj_.fetch_add(1, std::memory_order_release);
  }
  int dec_compaction_aborted(InstrumentedMutex* db_mutex) {
    db_mutex->AssertHeld();
    return compaction_aborted_.obj_.fetch_sub(1, std::memory_order_acq_rel) - 1;
  }

  int num_in_flight_compactions(InstrumentedMutex* db_mutex) const {
    db_mutex->AssertHeld();
    return num_in_flight_compactions_;
  }

  // Pending activation
  //
  // Background: activation is the first MANIFEST edit that sets the per-CF
  // format fence. A flush or compaction that copied or picked its options with
  // enable_blob_indirection on can still write that edit when it installs its
  // output, even if SetOptions turned the option off in the meantime. Such a
  // job is a "pending activation". Two counters and a per-memtable mark track
  // it:
  // 1. pending_blob_indirection_compactions_ (see
  //    BeginBlobIndirectionCompaction()).
  // 2. pending_blob_indirection_flushes_ (see BeginBlobIndirectionFlush()).
  // 3. The per-memtable mark, pending_blob_indirection_activation_ in
  //    ReadOnlyMemTable: FlushJob marks the first memtable that such a flush
  //    picked (MemTableList::BeginBlobIndirectionActivation()). The mark
  //    stays until the memtable is installed or rolled back. MemTableList
  //    counts the marked memtables.
  // HasPendingBlobIndirectionOutput() is true while any count or mark is set.

  // A compaction picked with enable_blob_indirection on calls Begin when it
  // takes its input Version and End when it releases it. While the count is
  // not zero, the CF may still get its first format fence, even if the option
  // was turned off. REQUIRES: DB mutex held.
  void BeginBlobIndirectionCompaction() {
    ++pending_blob_indirection_compactions_;
  }
  void EndBlobIndirectionCompaction() {
    assert(pending_blob_indirection_compactions_ > 0);
    --pending_blob_indirection_compactions_;
  }

  // A flush copies the options before it releases the DB mutex (for example
  // to sync closed WALs) and picks its memtables later. A flush whose copy has
  // enable_blob_indirection on calls Begin when it copies the options and End
  // when it returns. The memtable activation (MemTableList) covers the time
  // after the pick. So SetOptions sees the flush as pending during the whole
  // window. REQUIRES: DB mutex held.
  void BeginBlobIndirectionFlush() { ++pending_blob_indirection_flushes_; }
  void EndBlobIndirectionFlush() {
    assert(pending_blob_indirection_flushes_ > 0);
    --pending_blob_indirection_flushes_;
  }

  // True while a pending activation exists (see "Pending activation" above).
  // The CF may then get its first format fence. So SetOptions()
  // (PrepareMutableCFOptions()), ingestion and export treat the CF like a
  // fenced CF. The MANIFEST writer reads it through
  // CheckBlobIndirectionTableWriter() before it publishes SetOptions()
  // options. REQUIRES: DB mutex held.
  bool HasPendingBlobIndirectionOutput() const {
    return pending_blob_indirection_compactions_ != 0 ||
           pending_blob_indirection_flushes_ != 0 ||
           imm_.HasPendingBlobIndirectionActivation();
  }

  // True if the CF has the format fence or a pending activation (see "Pending
  // activation" above). Its flush and compaction outputs then need a
  // Block-Based Table writer and a supported compaction style.
  // REQUIRES: DB mutex held.
  bool HasBlobIndirectionStateOrPendingActivation() const;

  // True if the latest options have enable_blob_indirection on, or
  // HasBlobIndirectionStateOrPendingActivation() is true. Ingestion and
  // export treat such a CF as one that uses blob indirection; the MANIFEST
  // writer uses it in a debug check.
  // REQUIRES: DB mutex held.
  bool MayUseBlobIndirection() const;

  // Returns NotSupported if HasBlobIndirectionStateOrPendingActivation() is
  // true and `options` has no Block-Based Table writer, else OK. The MANIFEST
  // writer calls it just before it publishes the options of SetOptions(). It
  // is O(1). REQUIRES: DB mutex held.
  Status CheckBlobIndirectionTableWriter(const MutableCFOptions& options) const;
  void inc_num_in_flight_compactions(InstrumentedMutex* db_mutex) {
    db_mutex->AssertHeld();
    ++num_in_flight_compactions_;
  }
  void dec_num_in_flight_compactions(InstrumentedMutex* db_mutex) {
    db_mutex->AssertHeld();
    assert(num_in_flight_compactions_ > 0);
    --num_in_flight_compactions_;
  }

  // L0 files and pending compaction bytes stall writes only when the column
  // family can be compacted automatically, which requires
  // 'table_builder_supported' and no disable_auto_compactions.
  static std::pair<WriteStallCondition, WriteStallCause>
  GetWriteStallConditionAndCause(int num_unflushed_memtables, int num_l0_files,
                                 uint64_t num_compaction_needed_bytes,
                                 const MutableCFOptions& mutable_cf_options,
                                 const ImmutableCFOptions& immutable_cf_options,
                                 bool table_builder_supported);

  // Recalculate some stall conditions, which are changed only during
  // compaction, adding new memtable and/or recalculation of compaction score.
  WriteStallCondition RecalculateWriteStallConditions(
      const MutableCFOptions& mutable_cf_options);

  void set_initialized() { initialized_.store(true); }

  bool initialized() const { return initialized_.load(); }

  const ColumnFamilyOptions& initial_cf_options() {
    return initial_cf_options_;
  }

  // created_dirs remembers directory created, so that we don't need to call
  // the same data creation operation again.
  Status AddDirectories(
      std::map<std::string, std::shared_ptr<FSDirectory>>* created_dirs);

  FSDirectory* GetDataDir(size_t path_id) const;

  // full_history_ts_low_ can only increase.
  void SetFullHistoryTsLow(std::string ts_low) {
    assert(!ts_low.empty());
    const Comparator* ucmp = user_comparator();
    assert(ucmp);
    // Guard against resurrected full_history_ts_low persisted in MANIFEST
    // from previous DB sessions. This could happen if UDT was enabled and then
    // disabled.
    if (ucmp->timestamp_size() == 0) {
      return;
    }
    if (full_history_ts_low_.empty() ||
        ucmp->CompareTimestamp(ts_low, full_history_ts_low_) > 0) {
      full_history_ts_low_ = std::move(ts_low);
    }
  }

  const std::string& GetFullHistoryTsLow() const {
    const Comparator* ucmp = user_comparator();
    assert(ucmp);
    if (ucmp->timestamp_size() == 0) {
      assert(full_history_ts_low_.empty());
    }
    return full_history_ts_low_;
  }

  // REQUIRES: DB mutex held.
  // Return true if flushing up to MemTables with ID `max_memtable_id`
  // should be postponed to retain user-defined timestamps according to the
  // user's setting. Called by background flush job.
  bool ShouldPostponeFlushToRetainUDT(uint64_t max_memtable_id);

  ThreadLocalPtr* TEST_GetLocalSV() { return local_sv_.get(); }
  WriteBufferManager* write_buffer_mgr() { return write_buffer_manager_; }
  std::shared_ptr<CacheReservationManager>
  GetFileMetadataCacheReservationManager() {
    return file_metadata_cache_res_mgr_;
  }

  static const uint32_t kDummyColumnFamilyDataId;

  // Keep track of whether the mempurge feature was ever used.
  void SetMempurgeUsed() { mempurge_used_ = true; }
  bool GetMempurgeUsed() { return mempurge_used_; }

  // Allocate and return a new epoch number
  uint64_t NewEpochNumber() { return next_epoch_number_.fetch_add(1); }

  // Get the next epoch number to be assigned
  uint64_t GetNextEpochNumber() const { return next_epoch_number_.load(); }

  // Set the next epoch number to be assigned
  void SetNextEpochNumber(uint64_t next_epoch_number) {
    next_epoch_number_.store(next_epoch_number);
  }

  // Reset the next epoch number to be assigned
  void ResetNextEpochNumber() { next_epoch_number_.store(1); }

  // Recover the next epoch number of this CF and epoch number
  // of its files (if missing)
  void RecoverEpochNumbers();

  int GetUnflushedMemTableCountForWriteStallCheck() const {
    return (mem_->IsEmpty() ? 0 : 1) + imm_.NumNotFlushed();
  }

  // thread-safe, DB mutex not needed.
  bool AllowIngestBehind() const {
    return ioptions_.cf_allow_ingest_behind || ioptions_.allow_ingest_behind;
  }

  // Per-CF reader-writer lock that serializes IngestExternalFiles and file
  // drops (DeleteFilesInRanges, FIFO compaction) with range tombstone
  // conversion.
  port::RWMutex& GetIngestSstLock() { return ingest_sst_lock_; }

 private:
  friend class ColumnFamilySet;
  friend class DBImpl;
  ColumnFamilyData(
      uint32_t id, const std::string& name, Version* dummy_versions,
      Cache* table_cache, WriteBufferManager* write_buffer_manager,
      const ColumnFamilyOptions& options, const ImmutableDBOptions& db_options,
      const FileOptions* file_options, ColumnFamilySet* column_family_set,
      BlockCacheTracer* const block_cache_tracer,
      const std::shared_ptr<IOTracer>& io_tracer, const std::string& db_id,
      const std::string& db_session_id, bool read_only,
      bool options_are_sanitized, bool fast_sst_open = false);

  std::vector<std::string> GetDbPaths() const;

  // Recomputes max_replaced_cutoff_ and conflict_cutoff_. Requires the DB
  // mutex.
  void UpdateMaxReplacedCutoff();

  uint32_t id_;
  const std::string name_;
  Version* dummy_versions_;  // Head of circular doubly-linked list of versions.
  Version* current_;         // == dummy_versions->prev_

  std::atomic<int> refs_;  // outstanding references to ColumnFamilyData
  std::atomic<bool> initialized_;
  std::atomic<bool> dropped_;  // true if client dropped it

  // When user-defined timestamps in memtable only feature is enabled, this
  // flag indicates a successfully requested flush that should
  // skip being rescheduled and haven't undergone the rescheduling check yet.
  // This flag is cleared when a check skips rescheduling a FlushRequest.
  // With this flag, automatic flushes in regular cases can continue to
  // retain UDTs by getting rescheduled as usual while manual flushes and
  // error recovery flushes will proceed without getting rescheduled.
  std::atomic<bool> flush_skip_reschedule_;

  const InternalKeyComparator internal_comparator_;
  InternalTblPropCollFactories internal_tbl_prop_coll_factories_;

  const ColumnFamilyOptions initial_cf_options_;
  const ImmutableOptions ioptions_;
  MutableCFOptions mutable_cf_options_;

  const bool is_delete_range_supported_;
  const bool is_table_builder_supported_;

  std::unique_ptr<TableCache> table_cache_;
  std::unique_ptr<BlobFileCache> blob_file_cache_;
  std::unique_ptr<BlobSource> blob_source_;
  // Per-CF manager for write-path blob direct-write files.
  std::shared_ptr<BlobFilePartitionManager> blob_partition_manager_;
  // Owns the census. blob_reference_census_ points to the same object, so
  // readers that do not hold the DB mutex can load it.
  std::unique_ptr<BlobReferenceCensus> blob_reference_census_storage_;
  std::atomic<BlobReferenceCensus*> blob_reference_census_{nullptr};

  std::unique_ptr<InternalStats> internal_stats_;

  WriteBufferManager* write_buffer_manager_;

  MemTable* mem_;
  MemTableList imm_;
  SuperVersion* super_version_;

  // An ordinal representing the current SuperVersion. Updated by
  // InstallSuperVersion(), i.e. incremented every time super_version_
  // changes.
  std::atomic<uint64_t> super_version_number_;

  // See GetLastIngestVersionNumber(). Written under the DB mutex and read
  // without it. Readers load it after they load the last sequence number
  // (acquire), and the ingestion stores it before it publishes the sequence
  // number (release), so a reader that sees an ingested sequence number also
  // sees this value.
  RelaxedAtomic<uint64_t> last_ingest_version_number_{0};

  // See AddReplacedVersion(). Ordered by cutoff. Guarded by the DB mutex.
  struct ReplacedVersion {
    SequenceNumber cutoff;
    Version* version;
    bool pending;
  };
  std::vector<ReplacedVersion> replaced_versions_;
  // The largest cutoff in replaced_versions_, or 0 if it is empty. Written
  // under the DB mutex before the entry can serve a read.
  std::atomic<SequenceNumber> max_replaced_cutoff_{0};
  // The cutoff of the last successful replacement, or 0. A failed replacement
  // does not change it. Guarded by the DB mutex.
  SequenceNumber last_published_cutoff_ = 0;
  // See ConflictCutoff(). Written under the DB mutex.
  std::atomic<SequenceNumber> conflict_cutoff_{0};

  // Thread's local copy of SuperVersion pointer
  // This needs to be destructed before mutex_
  std::unique_ptr<ThreadLocalPtr> local_sv_;

  // pointers for a circular linked list. we use it to support iterations over
  // all column families that are alive (note: dropped column families can also
  // be alive as long as client holds a reference)
  ColumnFamilyData* next_;
  ColumnFamilyData* prev_;

  // This is the earliest log file number that contains data from this
  // Column Family. All earlier log files must be ignored and not
  // recovered from
  uint64_t log_number_;

  // An object that keeps all the compaction stats
  // and picks the next compaction
  std::unique_ptr<CompactionPicker> compaction_picker_;

  ColumnFamilySet* column_family_set_;

  std::unique_ptr<WriteControllerToken> write_controller_token_;

  // If true --> this ColumnFamily is currently present in DBImpl::flush_queue_
  bool queued_for_flush_;

  // If true, this ColumnFamily is in DBImpl::compaction_queue_ or its parked
  // compaction set.
  bool queued_for_compaction_;

  // State for the background census worker, protected by the DB mutex. DBImpl
  // keeps two intrusive lists of CFs, linked by next_blob_reference_census_:
  // the run queue and the retry list. While queued_for_blob_reference_census_
  // is true, the CF is in one of the lists or its census is running, and the
  // census scheduler holds one reference to the CF. A running census worker
  // releases that reference when it is done, or keeps it when it moves the CF
  // to the retry list. blob_reference_census_retry_micros_ is the time when the
  // retry list moves the CF back to the run queue. A CF with no failed build
  // can move back earlier when its census has new work.
  // blob_reference_census_failures_ counts failed builds in a row (capped at
  // 6). After a failure, the retry delay is 1 second, doubled for each failure
  // in a row, so at most 32 seconds.
  //
  // blob_reference_census_running_ is true while the census job runs this CF.
  // blob_reference_census_rerun_ is set when the CF needed a census run during
  // that time: an install during the run can publish the census itself (the
  // apply after an install), and then NeedsWorkerRun() is false when the run
  // ends. Route retirement runs only in the census job, so the flag makes the
  // job run the CF once more.
  bool queued_for_blob_reference_census_ = false;
  bool blob_reference_census_running_ = false;
  bool blob_reference_census_rerun_ = false;
  ColumnFamilyData* next_blob_reference_census_ = nullptr;
  uint64_t blob_reference_census_retry_micros_ = 0;
  std::atomic<uint64_t> indirect_blob_gc_candidates_since_micros_{0};

  // Read outside the DB mutex by compaction workers (acquire-loaded roughly
  // every 1024 records in ProcessKeyValueCompaction). Given its own cache line
  // via CacheAlignedWrapper to avoid false sharing with the DB-mutex-written
  // fields packed around it.
  CacheAlignedWrapper<std::atomic<int>> compaction_aborted_{};

  // Per-CF count of compactions "in flight" for AbortCompactions(): a picked
  // Compaction (or one CompactFiles call), tracked from
  // BeginInFlightCompaction() until EndInFlightCompaction() at the end of
  // BackgroundCompaction, so it covers the NotifyOnCompactionCompleted window
  // that CompactionPicker's compactions_in_progress_ set does not. NOT the same
  // as DBImpl::num_running_compactions_ (which counts BackgroundCallCompaction
  // worker invocations, backs the public rocksdb.num-running-compactions
  // property, and excludes CompactFiles). Protected by the DB mutex.
  int num_in_flight_compactions_{0};
  // The census failure count (see the census worker state above). It sits
  // next to the int above, so that both fill one 8-byte slot.
  uint32_t blob_reference_census_failures_ = 0;
  size_t pending_blob_indirection_compactions_ = 0;
  size_t pending_blob_indirection_flushes_ = 0;

  uint64_t prev_compaction_needed_bytes_;

  // if the database was opened with 2pc enabled
  bool allow_2pc_;

  // Memtable id to track flush.
  uint64_t last_memtable_id_;

  // Directories corresponding to cf_paths.
  std::vector<std::shared_ptr<FSDirectory>> data_dirs_;

  bool db_paths_registered_;

  std::string full_history_ts_low_;

  // For charging memory usage of file metadata created for newly added files to
  // a Version associated with this CFD
  std::shared_ptr<CacheReservationManager> file_metadata_cache_res_mgr_;
  bool mempurge_used_;

  std::atomic<uint64_t> next_epoch_number_;

  // Taken in read mode by IngestExternalFiles() and by file drops
  // (DeleteFilesInRanges(), FIFO compaction), and tried in write mode by range
  // tombstone conversion. See also MemTable::ingest_seqno_barrier_ and
  // MemTable::ingest_version_barrier_.
  port::RWMutex ingest_sst_lock_;
};

// ColumnFamilySet has interesting thread-safety requirements
// * CreateColumnFamily() or RemoveColumnFamily() -- need to be protected by DB
// mutex AND executed in the write thread.
// CreateColumnFamily() should ONLY be called from VersionSet::LogAndApply() AND
// single-threaded write thread. It is also called during Recovery and in
// DumpManifest().
// RemoveColumnFamily() is only called from SetDropped(). DB mutex needs to be
// held and it needs to be executed from the write thread. SetDropped() also
// guarantees that it will be called only from single-threaded LogAndApply(),
// but this condition is not that important.
// * Iteration -- hold DB mutex. If you want to release the DB mutex in the
// body of the iteration, wrap in a RefedColumnFamilySet.
// * GetDefault() -- thread safe
// * GetColumnFamily() -- either inside of DB mutex or from a write thread
// * GetNextColumnFamilyID(), GetMaxColumnFamily(), UpdateMaxColumnFamily(),
// NumberOfColumnFamilies -- inside of DB mutex
class ColumnFamilySet {
 public:
  // ColumnFamilySet supports iteration
  class iterator {
   public:
    explicit iterator(ColumnFamilyData* cfd) : current_(cfd) {}
    // NOTE: minimum operators for for-loop iteration
    iterator& operator++() {
      current_ = current_->next_;
      return *this;
    }
    bool operator!=(const iterator& other) const {
      return this->current_ != other.current_;
    }
    ColumnFamilyData* operator*() { return current_; }

   private:
    ColumnFamilyData* current_;
  };

  ColumnFamilySet(const std::string& dbname,
                  const ImmutableDBOptions* db_options,
                  const FileOptions& file_options, Cache* table_cache,
                  WriteBufferManager* _write_buffer_manager,
                  WriteController* _write_controller,
                  BlockCacheTracer* const block_cache_tracer,
                  const std::shared_ptr<IOTracer>& io_tracer,
                  const std::string& db_id, const std::string& db_session_id,
                  bool fast_sst_open = false);
  ~ColumnFamilySet();

  ColumnFamilyData* GetDefault() const;
  // GetColumnFamily() calls return nullptr if column family is not found
  ColumnFamilyData* GetColumnFamily(uint32_t id) const;
  ColumnFamilyData* GetColumnFamily(const std::string& name) const;
  // this call will return the next available column family ID. it guarantees
  // that there is no column family with id greater than or equal to the
  // returned value in the current running instance or anytime in RocksDB
  // instance history.
  uint32_t GetNextColumnFamilyID();
  uint32_t GetMaxColumnFamily();
  void UpdateMaxColumnFamily(uint32_t new_max_column_family);
  size_t NumberOfColumnFamilies() const;

  ColumnFamilyData* CreateColumnFamily(const std::string& name, uint32_t id,
                                       Version* dummy_version,
                                       const ColumnFamilyOptions& options,
                                       bool read_only,
                                       bool options_are_sanitized);

  const UnorderedMap<uint32_t, size_t>& GetRunningColumnFamiliesTimestampSize()
      const {
    return running_ts_sz_;
  }

  const UnorderedMap<uint32_t, size_t>&
  GetColumnFamiliesTimestampSizeForRecord() const {
    return ts_sz_for_record_;
  }

  iterator begin() { return iterator(dummy_cfd_->next_); }
  iterator end() { return iterator(dummy_cfd_); }

  Cache* get_table_cache() { return table_cache_; }

  bool GetFastSstOpen() const { return fast_sst_open_; }
  void SetFastSstOpen(bool v) { fast_sst_open_ = v; }

  WriteBufferManager* write_buffer_manager() { return write_buffer_manager_; }

  void SetFlushInitiator(FlushInitiator* flush_initiator) {
    flush_initiator_ = flush_initiator;
  }

  FlushInitiator* flush_initiator() const { return flush_initiator_; }

  void RefreshFlushableMemAccounting();

  // Coalesces accounting rebuilds while a caller removes multiple column
  // families. Both methods require the DB mutex.
  void BeginBulkFlushableMemAccountingUpdate();
  void EndBulkFlushableMemAccountingUpdate();

  WriteController* write_controller() { return write_controller_; }

 private:
  friend class ColumnFamilyData;
  // helper function that gets called from cfd destructor
  // REQUIRES: DB mutex held
  void RemoveColumnFamily(ColumnFamilyData* cfd);

  // column_families_ and column_family_data_ need to be protected:
  // * when mutating both conditions have to be satisfied:
  // 1. DB mutex locked
  // 2. thread currently in single-threaded write thread
  // * when reading, at least one condition needs to be satisfied:
  // 1. DB mutex locked
  // 2. accessed from a single-threaded write thread
  UnorderedMap<std::string, uint32_t> column_families_;
  UnorderedMap<uint32_t, ColumnFamilyData*> column_family_data_;

  // Mutating / reading `running_ts_sz_` and `ts_sz_for_record_` follow
  // the same requirements as `column_families_` and `column_family_data_`.
  // Mapping from column family id to user-defined timestamp size for all
  // running column families.
  UnorderedMap<uint32_t, size_t> running_ts_sz_;
  // Mapping from column family id to user-defined timestamp size for
  // column families with non-zero user-defined timestamp size.
  UnorderedMap<uint32_t, size_t> ts_sz_for_record_;

  int bulk_flushable_mem_accounting_depth_ = 0;
  bool bulk_flushable_mem_accounting_dirty_ = false;

  uint32_t max_column_family_;
  const FileOptions file_options_;

  ColumnFamilyData* dummy_cfd_;
  // We don't hold the refcount here, since default column family always exists
  // We are also not responsible for cleaning up default_cfd_cache_. This is
  // just a cache that makes common case (accessing default column family)
  // faster
  ColumnFamilyData* default_cfd_cache_;

  const std::string db_name_;
  const ImmutableDBOptions* const db_options_;
  Cache* table_cache_;
  WriteBufferManager* write_buffer_manager_;
  FlushInitiator* flush_initiator_ = nullptr;
  WriteController* write_controller_;
  BlockCacheTracer* const block_cache_tracer_;
  std::shared_ptr<IOTracer> io_tracer_;
  const std::string& db_id_;
  std::string db_session_id_;
  bool fast_sst_open_;
};

// A wrapper for ColumnFamilySet that supports releasing DB mutex during each
// iteration over the iterator, because the cfd is Refed and Unrefed during
// each iteration to prevent concurrent CF drop from destroying it (until
// Unref).
class RefedColumnFamilySet {
 public:
  explicit RefedColumnFamilySet(ColumnFamilySet* cfs) : wrapped_(cfs) {}

  class iterator {
   public:
    explicit iterator(ColumnFamilySet::iterator wrapped) : wrapped_(wrapped) {
      MaybeRef(*wrapped_);
    }
    // No copying allowed
    iterator(const iterator&) = delete;
    iterator& operator=(const iterator&) = delete;
    iterator(iterator&&) = delete;
    iterator& operator=(iterator&&) = delete;
    ~iterator() { MaybeUnref(*wrapped_); }
    inline void MaybeRef(ColumnFamilyData* cfd) {
      if (cfd->GetID() != ColumnFamilyData::kDummyColumnFamilyDataId) {
        cfd->Ref();
      }
    }
    inline void MaybeUnref(ColumnFamilyData* cfd) {
      if (cfd->GetID() != ColumnFamilyData::kDummyColumnFamilyDataId) {
        cfd->UnrefAndTryDelete();
      }
    }
    // NOTE: minimum operators for for-loop iteration
    inline iterator& operator++() {
      ColumnFamilyData* old = *wrapped_;
      ++wrapped_;
      // Can only unref & potentially free cfd after accessing its next_
      MaybeUnref(old);
      MaybeRef(*wrapped_);
      return *this;
    }
    inline bool operator!=(const iterator& other) const {
      return this->wrapped_ != other.wrapped_;
    }
    inline ColumnFamilyData* operator*() { return *wrapped_; }

   private:
    ColumnFamilySet::iterator wrapped_;
  };

  iterator begin() { return iterator(wrapped_->begin()); }
  iterator end() { return iterator(wrapped_->end()); }

 private:
  ColumnFamilySet* wrapped_;
};

// We use ColumnFamilyMemTablesImpl to provide WriteBatch a way to access
// memtables of different column families (specified by ID in the write batch)
class ColumnFamilyMemTablesImpl : public ColumnFamilyMemTables {
 public:
  explicit ColumnFamilyMemTablesImpl(ColumnFamilySet* column_family_set)
      : column_family_set_(column_family_set), current_(nullptr) {}

  // Constructs a ColumnFamilyMemTablesImpl equivalent to one constructed
  // with the arguments used to construct *orig.
  explicit ColumnFamilyMemTablesImpl(ColumnFamilyMemTablesImpl* orig)
      : column_family_set_(orig->column_family_set_), current_(nullptr) {}

  // sets current_ to ColumnFamilyData with column_family_id
  // returns false if column family doesn't exist
  // REQUIRES: use this function of DBImpl::column_family_memtables_ should be
  //           under a DB mutex OR from a write thread
  bool Seek(uint32_t column_family_id) override;

  // Returns log number of the selected column family
  // REQUIRES: under a DB mutex OR from a write thread
  uint64_t GetLogNumber() const override;

  // REQUIRES: Seek() called first
  // REQUIRES: use this function of DBImpl::column_family_memtables_ should be
  //           under a DB mutex OR from a write thread
  MemTable* GetMemTable() const override;

  // Returns column family handle for the selected column family
  // REQUIRES: use this function of DBImpl::column_family_memtables_ should be
  //           under a DB mutex OR from a write thread
  ColumnFamilyHandle* GetColumnFamilyHandle() override;

  // Cannot be called while another thread is calling Seek().
  // REQUIRES: use this function of DBImpl::column_family_memtables_ should be
  //           under a DB mutex OR from a write thread
  ColumnFamilyData* current() override { return current_; }

 private:
  ColumnFamilySet* column_family_set_;
  ColumnFamilyData* current_;
  ColumnFamilyHandleInternal handle_;
};

uint32_t GetColumnFamilyID(ColumnFamilyHandle* column_family);

const Comparator* GetColumnFamilyUserComparator(
    ColumnFamilyHandle* column_family);

const ImmutableOptions& GetImmutableOptions(ColumnFamilyHandle* column_family);

}  // namespace ROCKSDB_NAMESPACE
