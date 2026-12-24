//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/advanced_options.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/wide_columns.h"
#include "rocksdb/write_batch.h"
#include "util/hash_containers.h"

// This file has the write-path transformer of blob direct write
// (BlobWriteBatchTransformer) and its reverse step at recovery
// (BlobDirectWriteRecoveryResolver).

namespace ROCKSDB_NAMESPACE {

class BlobFilePartitionManager;
class BlobFileReader;
class BlobIndex;
class Cache;
class ColumnFamilyData;
class ColumnFamilySet;

// Callback to look up per-CF blob settings.
struct BlobDirectWriteSettings {
  // Whether this column family should attempt direct-write blob separation.
  bool enable_blob_direct_write = false;
  // Minimum value size eligible for direct-write blob separation.
  uint64_t min_blob_size = 0;
  // Compression to use for newly written blob records.
  CompressionType compression_type = kNoCompression;
  // Compression options for newly written blob records.
  CompressionOptions compression_opts;
  // Raw pointer -- the Cache is owned by ColumnFamilyOptions and outlives all
  // settings snapshots. Using raw avoids 2 atomic ref-count ops per Put().
  Cache* blob_cache = nullptr;
  // Blob-cache prepopulation policy for direct-write records.
  PrepopulateBlobCache prepopulate_blob_cache = PrepopulateBlobCache::kDisable;
};

using BlobDirectWriteSettingsProvider =
    std::function<BlobDirectWriteSettings(uint32_t column_family_id)>;

// Callback to look up per-CF partition manager.
using BlobPartitionManagerProvider =
    std::function<BlobFilePartitionManager*(uint32_t column_family_id)>;

// Transforms a WriteBatch by writing large values directly to blob files
// and replacing them with BlobIndex entries. Non-qualifying entries
// (small values, deletes, merges, etc.) are passed through unchanged.
class BlobWriteBatchTransformer : public WriteBatch::Handler {
 public:
  struct RollbackInfo {
    // Manager that owns the file updated during transform.
    BlobFilePartitionManager* partition_mgr = nullptr;
    // Blob file number written during transform.
    uint64_t file_number = 0;
    // Number of blob records appended to that file.
    uint64_t count = 0;
    // Number of bytes appended to that file.
    uint64_t bytes = 0;
  };

  // Builds the final serialized entity for one PutEntity write.
  //
  // `columns` must already be sorted by column name. When direct-write blob
  // separation is enabled and one or more columns meet `min_blob_size`, this
  // writes those columns to blob files and returns a V2 entity containing
  // BlobIndex references. Otherwise, if `serialize_inline_entity` is true, it
  // returns a normal V1 entity with all columns inline.
  //
  // `rollback_infos`, when provided, is appended with the exact blob writes
  // performed before the method returns, even if it later fails, so callers
  // can account those bytes as initial garbage.
  static Status MaybePreprocessWideColumns(
      const WriteOptions& write_options, uint32_t column_family_id,
      const Slice& key, const WideColumns& columns,
      BlobFilePartitionManager* partition_mgr,
      const BlobDirectWriteSettings& settings, bool serialize_inline_entity,
      std::string* entity, bool* transformed,
      std::vector<RollbackInfo>* rollback_infos = nullptr);

  // Constructs a per-batch transformer. Most callers should use
  // TransformBatch() instead of driving the handler directly.
  BlobWriteBatchTransformer(
      const BlobPartitionManagerProvider& partition_mgr_provider,
      WriteBatch* output_batch,
      const BlobDirectWriteSettingsProvider& settings_provider,
      const WriteOptions& write_options);

  // Transform a WriteBatch. If no values qualify for blob separation,
  // output_batch will be empty and the caller should use the original batch.
  // If any values are separated, output_batch contains the full transformed
  // batch. used_managers (if non-null) receives the set of partition managers
  // that had data written to them, so the caller can flush/sync them.
  // rollback_infos (if non-null) receives the exact file/count/byte writes so
  // a failed transformed attempt can be accounted as initial garbage. Partial
  // results are returned even if this method fails after some blob writes.
  static Status TransformBatch(
      const WriteOptions& write_options, WriteBatch* input_batch,
      WriteBatch* output_batch,
      const BlobPartitionManagerProvider& partition_mgr_provider,
      const BlobDirectWriteSettingsProvider& settings_provider,
      bool* transformed,
      std::vector<BlobFilePartitionManager*>* used_managers = nullptr,
      std::vector<RollbackInfo>* rollback_infos = nullptr);

  // WriteBatch::Handler overrides
  Status PutCF(uint32_t column_family_id, const Slice& key,
               const Slice& value) override;

  Status TimedPutCF(uint32_t column_family_id, const Slice& key,
                    const Slice& value, uint64_t write_time) override;

  Status PutEntityCF(uint32_t column_family_id, const Slice& key,
                     const Slice& entity) override;

  Status DeleteCF(uint32_t column_family_id, const Slice& key) override;

  Status SingleDeleteCF(uint32_t column_family_id, const Slice& key) override;

  Status DeleteRangeCF(uint32_t column_family_id, const Slice& begin_key,
                       const Slice& end_key) override;

  Status MergeCF(uint32_t column_family_id, const Slice& key,
                 const Slice& value) override;

  Status PutBlobIndexCF(uint32_t column_family_id, const Slice& key,
                        const Slice& value) override;

  void LogData(const Slice& blob) override;

  Status MarkBeginPrepare(bool unprepared = false) override;
  Status MarkEndPrepare(const Slice& xid) override;
  Status MarkCommit(const Slice& xid) override;
  Status MarkCommitWithTimestamp(const Slice& xid, const Slice& ts) override;
  Status MarkRollback(const Slice& xid) override;
  Status MarkNoop(bool empty_batch) override;

  // Returns true once at least one value has been rewritten to a BlobIndex.
  bool HasTransformed() const { return has_transformed_; }

 private:
  // Callback to look up the partition manager for a given column family ID.
  BlobPartitionManagerProvider partition_mgr_provider_;
  // Output batch that receives transformed entries (BlobIndex for qualifying
  // values, passthrough for everything else).
  WriteBatch* output_batch_;
  // Callback to look up blob direct write settings for a given CF ID.
  BlobDirectWriteSettingsProvider settings_provider_;
  // Write options from the caller, forwarded to WriteBlob calls.
  const WriteOptions& write_options_;
  // True once at least one value has been separated into a blob file.
  bool has_transformed_ = false;
  // Reusable buffer for encoding BlobIndex entries (avoids per-Put alloc).
  std::string blob_index_buf_;
  // Per-batch cache of the last CF's settings and manager, avoiding
  // redundant provider lookups when consecutive entries share the same CF.
  uint32_t cached_cf_id_ = UINT32_MAX;
  // Cached settings for `cached_cf_id_`.
  BlobDirectWriteSettings cached_settings_;
  // Cached partition manager for `cached_cf_id_`.
  BlobFilePartitionManager* cached_partition_mgr_ = nullptr;
  // Set of partition managers that received data during this batch,
  // returned to the caller so it can flush/sync them.
  UnorderedSet<BlobFilePartitionManager*> used_managers_;
  // Exact blob writes performed during this batch. We only aggregate these
  // entries if rollback is needed so the normal path keeps minimal overhead.
  std::vector<RollbackInfo> rollback_infos_;
};

// Builds an in-memory replay batch for a WAL record during recovery. In that
// batch, values read from blob files that are not in the MANIFEST are raw
// again. The WAL on disk keeps its original references, so a later open can
// still need those blob files (see DBImpl::wal_replay_blob_files_).
//
// Background: blob direct write appends each large value to an open blob file
// first. The WAL record and the memtable then hold only a BlobIndex that
// points to the value. An open blob file is added to the MANIFEST only when
// the memtable that refers to it is flushed. After a crash, WAL replay can
// therefore meet a BlobIndex whose file is on disk but in no column family's
// MANIFEST state. An "unregistered blob file" is a blob file on disk that is
// in no column family's MANIFEST state. The file may have no footer, and its
// tail can be torn. DBImpl deletes the file later (see
// DBImpl::wal_replay_blob_files_).
//
// Replay: the steps for each WAL record are:
//
//   WAL record --> Resolve(): scan for values in unregistered blob files
//                   |                                |
//               found one                          none
//                   v                                v
//          copy of the record               the record as it is
//            with raw values                         |
//                   |                                |
//                   +---------- WAL filter ----------+
//                                    |
//                                    v
//                             memtable insert --> flush (writes the raw values)
//
// Before DBImpl passes a WAL record to the WAL filter and the memtable,
// Resolve() reads every value that the record keeps in an unregistered blob
// file. The blob reader checks the record key and checksum.
// Resolve() then builds a copy of the record where each such value is raw
// again: a PutBlobIndex becomes a Put, and for a wide-column entity, the copy
// stores each recovered column value inline. The copy keeps the sequence
// number and the entry order. The next memtable flush writes the raw values
// with the current blob settings: to new blob files, or inline if blob files
// are off. References to blob files that are in the MANIFEST stay as they
// are, also a column of an entity whose other columns are recovered.
//
// 2PC: a record that needs a rewrite keeps its WriteCommitted 2PC markers
// exactly, so recovery rebuilds a prepared transaction as before.
//
// Errors:
// - The value cannot be read (a file that recovery did not find, a torn
//   record, a checksum mismatch): Corruption, and no copy. The caller reports
//   a corrupted WAL record, so `wal_recovery_mode` decides whether recovery
//   stops, fails, or skips it.
//   For such a Corruption, corruption_is_unwritten_tail() tells whether the
//   value is only an unwritten tail, which a power loss alone can cause.
// - The column family has enable_blob_files off, and the file is neither in
//   its current Version nor an unregistered blob file (and, in a read-only
//   open, not on disk): the BlobIndex is kept unchanged. It can belong to the
//   stackable BlobDB.
// - A file that recovery found, but that returns NotFound when the reader
//   opens it: an I/O error, which fails the open (see GetReader()).
// - The record needs a rewrite and has a WritePrepared or WriteUnprepared
//   marker, or a value that needs a rewrite inside a prepare section:
//   NotSupported, which fails the open. The write path never produces either
//   (see Rewriter in the .cc file).
// - Any other error, such as an I/O error: returned unchanged, which fails the
//   open.
//
// Read-only opens: in a read-only open, blob discovery adds no directory
// listing, and the open can run while the primary DB is still writing. The
// primary can create a blob file after recovery started, or append to a file
// after this class opened it. So CheckBlobIndex() looks up an unknown file on
// disk once, and ReadValue() reopens a file once when a value ends past the
// size seen at open.
//
// Threading: recovery is single threaded and holds the DB mutex, so this
// class has no locking.
class BlobDirectWriteRecoveryResolver {
 public:
  // `column_families` gives, for each column family, the blob files in its
  // current Version, its log number (WAL files older than it are already
  // flushed for this column family), and the directory of its blob files. It
  // must outlive this object.
  // `unregistered_blob_files` lists the blob file numbers that are on disk but
  // in no column family's MANIFEST state. `read_only` is true for a read-only
  // open (see CheckBlobIndex()). `check_unwritten_tail` is true when the
  // caller uses corruption_is_unwritten_tail() (kTolerateCorruptedTailRecords
  // with paranoid_checks=true); otherwise a failed read skips the check, which
  // can read up to the rest of the file.
  BlobDirectWriteRecoveryResolver(
      const ColumnFamilySet* column_families, const FileOptions& file_options,
      UnorderedSet<uint64_t> unregistered_blob_files, bool read_only,
      bool check_unwritten_tail);
  ~BlobDirectWriteRecoveryResolver();

  BlobDirectWriteRecoveryResolver(const BlobDirectWriteRecoveryResolver&) =
      delete;
  BlobDirectWriteRecoveryResolver& operator=(
      const BlobDirectWriteRecoveryResolver&) = delete;

  // If `batch`, which was read from WAL `wal_number`, has a value in an
  // unregistered blob file, sets `*resolved_batch` to the rewritten copy.
  // Otherwise leaves `*resolved_batch` empty, and the caller uses `batch`.
  // Entries that the memtable insert skips (missing or dropped column family,
  // or a column family whose log number is newer than `wal_number`) are copied
  // unchanged, because their blob files can be gone already.
  Status Resolve(uint64_t wal_number, const WriteBatch& batch,
                 std::unique_ptr<WriteBatch>* resolved_batch);

  // The unregistered blob files: the files given to the constructor, plus
  // the files that CheckBlobIndex() found on disk later in a read-only open.
  const UnorderedSet<uint64_t>& unregistered_blob_files() const {
    return unregistered_blob_files_;
  }

  // The unregistered blob files that a WAL record checked by Resolve()
  // referred to.
  const UnorderedSet<uint64_t>& referenced_blob_files() const {
    return referenced_blob_files_;
  }

  // Records that a later open may need blob files whose references this
  // replay could not check. Resolve() calls it for a record whose value cannot
  // be read, even if replay skips the record and goes on. The WAL loop calls
  // it for a WAL filter stop, a corruption stop, corruption that the WAL
  // reader reports (also when the error is ignored), and a WAL that cannot be
  // opened. A WAL filter that skips one record does not need it: Resolve()
  // runs first, so the references of that record are checked. After a
  // successful read-write open with this mark, every unregistered file that
  // the resolver found is kept.
  void MarkReplayIncomplete() { replay_incomplete_ = true; }
  bool replay_incomplete() const { return replay_incomplete_; }

  // Records that replay dropped a WAL record because a blob value of it could
  // not be read. A read-write open then flushes all recovered data, also with
  // avoid_flush_during_recovery, so that the WAL with the dropped record
  // becomes obsolete (see MaybeFlushFinalMemtableOrRestoreActiveLogFiles() in
  // db_impl_open.cc). Otherwise that WAL stays live, the next session reuses
  // the sequence numbers of the dropped record, and a later open would replay
  // the WAL again.
  // `wal_number` and `offset` locate the record (log::Reader::
  // LastRecordOffset()); the first dropped record is kept, for a WAL replay
  // cutoff (see WalReplayCutoff and DBImpl::MaybeAddWalReplayCutoff()).
  void MarkRecordDropped(uint64_t wal_number, uint64_t offset) {
    if (!record_dropped_) {
      record_dropped_ = true;
      first_dropped_wal_number_ = wal_number;
      first_dropped_offset_ = offset;
    }
  }
  bool record_dropped() const { return record_dropped_; }
  uint64_t first_dropped_wal_number() const {
    return first_dropped_wal_number_;
  }
  uint64_t first_dropped_offset() const { return first_dropped_offset_; }

  // Number of values that Resolve() made raw again.
  uint64_t resolved_value_count() const { return resolved_value_count_; }

  // After Resolve() returned Corruption: true if the value that failed is an
  // unwritten tail, so a power loss before the blob file was synced explains
  // the loss. That is the case when recovery did not find its blob file (this
  // class reads only blob files that are in no Version, so only the WAL refers
  // to it; see CheckBlobIndex()), or when the value is an unwritten tail of an
  // existing blob file (see IsUnwrittenTail()). A blob file that recovery found
  // but cannot open gives an I/O error, not a Corruption (see GetReader()).
  // Background: every WAL sync first syncs the blob files and the directory
  // entries of new blob files, so after a power loss alone a blob file of a
  // synced WAL record is never missing. False for every other Corruption, such
  // as a checksum or key mismatch inside the written part of the file, a
  // BlobIndex that cannot be decoded, or a value in a sealed blob file.
  // kTolerateCorruptedTailRecords stops replay quietly only when this is true
  // (and the MANIFEST does not show that the WAL record was synced, see
  // DBImpl::ProcessLogRecord()), and fails the open otherwise.
  bool corruption_is_unwritten_tail() const {
    return corruption_is_unwritten_tail_;
  }

 private:
  // Resolve() makes two passes over a batch. Scanner only checks if any value
  // needs a rewrite, so most batches are not copied. Rewriter then builds the
  // copy.
  class Scanner;
  class Rewriter;

  // Returns the column family whose memtable receives entries for
  // `column_family_id` from WAL `wal_number`, or null if the insert skips
  // them.
  ColumnFamilyData* GetReplayedColumnFamily(uint32_t column_family_id,
                                            uint64_t wal_number) const;

  // Sets `*needs_resolve` if `blob_index` points into an unregistered blob
  // file. Returns Corruption, and sets corruption_is_unwritten_tail_, if the
  // file is neither in the MANIFEST nor on disk and the column family has
  // enable_blob_files on. If enable_blob_files
  // is off, the BlobIndex is kept unchanged (see the comment in
  // CheckBlobIndex()).
  Status CheckBlobIndex(ColumnFamilyData* cfd, const BlobIndex& blob_index,
                        bool* needs_resolve);

  // Sets `*reader` to the open reader of unregistered blob file
  // `file_number`, and opens one if needed. Recovery found the file, so a
  // NotFound when opening it returns an I/O error, which fails the open.
  Status GetReader(ColumnFamilyData* cfd, uint64_t wal_number,
                   uint64_t file_number, BlobFileReader** reader);

  // Reads one value from an unregistered blob file into `*value`.
  Status ReadValue(ColumnFamilyData* cfd, uint64_t wal_number,
                   const Slice& user_key, const BlobIndex& blob_index,
                   std::string* value);

  // Returns true if the blob record of `user_key` at `blob_index` is an
  // unwritten tail of its blob file. Background: a power loss can lose the end
  // of a blob file that was not synced. Then the file is shorter than the
  // record, or the file system shows the lost end as zero bytes. ReadValue()
  // calls this only after the read failed with Corruption. The record is an
  // unwritten tail if all of these hold:
  //  1. The blob file exists, and it is not sealed: its last
  //     BlobLogFooter::kSize (32) bytes are not a valid footer. The seal
  //     appends the footer as the last write and then syncs the file
  //     (BlobLogWriter::AppendFooter()), so a valid footer shows that the
  //     file was written in full, and a damaged value in it is treated as
  //     real corruption. If a power loss during that sync kept the footer but
  //     lost earlier bytes, the open fails. That is the safe side: it does not
  //     drop data quietly.
  //  2. The value ends past the end of the file (the whole record or only its
  //     end is missing), or every byte from the start of the record to the end
  //     of the file is zero.
  // Any I/O error during these checks returns false, so the open fails.
  bool IsUnwrittenTail(ColumnFamilyData* cfd, const Slice& user_key,
                       const BlobIndex& blob_index);

  // Sets corruption_is_unwritten_tail_ for a Corruption `s` of ReadValue()
  // when check_unwritten_tail_ is set, and returns `s`.
  Status ClassifyReadError(ColumnFamilyData* cfd, const Slice& user_key,
                           const BlobIndex& blob_index, Status s);

  const ColumnFamilySet* const column_families_;
  const FileOptions file_options_;
  const bool read_only_;
  // See the constructor.
  const bool check_unwritten_tail_;
  // Memory: unregistered_blob_files_, missing_blob_files_ and
  // referenced_blob_files_ hold one file number for each distinct blob file
  // that recovery found or looked up, so they grow with the number of such
  // files, not with the number of records. readers_ is capped separately by
  // kMaxOpenReaders. The resolver lives only during recovery. After the open,
  // DBImpl keeps a copy of the needed file numbers in
  // DBImpl::wal_replay_blob_files_.
  // Size estimate: each entry is one uint64_t file number (8 bytes) plus the
  // hash table overhead, which depends on the container and the build, so
  // about 16 to 32 bytes per entry. For example, with 1,000 unregistered blob
  // files, one set uses about 16 to 32 KB. At the end of recovery,
  // FinishBlobRecoveryResolver() copies one set into
  // DBImpl::wal_replay_blob_files_ before the resolver is freed, so the peak
  // is the resolver sets plus one more set of up to the same size.
  //
  // Blob files on disk that are in no column family's MANIFEST state.
  UnorderedSet<uint64_t> unregistered_blob_files_;
  // File numbers that CheckBlobIndex() found neither in the MANIFEST nor on
  // disk, so that it checks the disk only once for each.
  UnorderedSet<uint64_t> missing_blob_files_;
  // The most readers that stay open at the same time. 64 is a choice, not a
  // measured value: replay reads from few files at a time (about one per
  // partition and column family), and 64 open files stay far below common
  // open-file limits.
  static constexpr size_t kMaxOpenReaders = 64;
  // Open readers of unregistered blob files, at most kMaxOpenReaders.
  UnorderedMap<uint64_t, std::unique_ptr<BlobFileReader>> readers_;
  // See referenced_blob_files().
  UnorderedSet<uint64_t> referenced_blob_files_;
  // See MarkReplayIncomplete().
  bool replay_incomplete_ = false;
  // See record_dropped().
  bool record_dropped_ = false;
  uint64_t first_dropped_wal_number_ = 0;
  uint64_t first_dropped_offset_ = 0;
  // See resolved_value_count().
  uint64_t resolved_value_count_ = 0;
  // See corruption_is_unwritten_tail(). Resolve() clears it.
  bool corruption_is_unwritten_tail_ = false;
};

}  // namespace ROCKSDB_NAMESPACE
