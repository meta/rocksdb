//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "db/db_impl/db_impl_follower.h"

namespace ROCKSDB_NAMESPACE {

// A tail reader (DB::OpenAsTailReader()): a follower of a fence-mode writer
// (see DBOptions::fence_mode) that the application also writes to.
//
// Background: the application applies one input stream to two DBs. The
// writer flushes it to SST files. The reader keeps it only in memtables and
// serves reads from its memtables together with the writer's SST files,
// which it reads from the writer's MANIFEST at open, through hard links.
//
// What this class adds to the follower:
// - Writes. A write goes through DBImpl::WriteImpl() with the WAL forced off
//   (tail_reader_mode_). Sequence numbers start at reader_seqno_base, above
//   every writer sequence number, so a reader record wins over the writer's
//   copy of an older record.
// - Seals. A full memtable, and SealAtFence(), make the mutable memtable
//   immutable without a WAL, a MANIFEST write or a flush
//   (SwitchMemtableForSeal()). The reader never flushes, and its close drops
//   its memtables.
// - Write stops. A write waits like a normal write stop while the memtables
//   use tail_reader_memtable_budget_bytes or more, or while a column family
//   has tail_reader_max_immutable_memtables immutable memtables (the open sets
//   max_write_buffer_number from it). See "Write stops" in
//   DB::OpenAsTailReader() for the full rule.
//
// Reads. The reader takes the writer's state once, at open, and no catch-up
// runs after it. So every read sees the open-time Version plus the reader's
// memtables, read at the latest reader sequence number. Get(), MultiGet() and
// NewIterator() of a secondary already read the current SuperVersion at
// LastSequence(), so they see reader writes without a change. On a secondary
// or follower, only NewIterators() uses the published read view
// (DBImplSecondary::SecondaryReadView), which is published only at open and at
// catch-up. So in reader mode, NewIterators() takes the current SuperVersions
// under the DB mutex (DBImplSecondary::NewIteratorsImpl()).
class DBImplTailReader : public DBImplFollower {
 public:
  DBImplTailReader(const DBOptions& db_options, std::unique_ptr<Env>&& env,
                   const std::string& dbname, std::string src_path);
  ~DBImplTailReader() override = default;

  // The follower rejects writes; a tail reader takes them. DBImpl's
  // functions build a WriteBatch and call Write().
  using DBImpl::Put;
  Status Put(const WriteOptions& options, ColumnFamilyHandle* column_family,
             const Slice& key, const Slice& value) override {
    return DBImpl::Put(options, column_family, key, value);
  }
  using DBImpl::PutEntity;
  Status PutEntity(const WriteOptions& options,
                   ColumnFamilyHandle* column_family, const Slice& key,
                   const WideColumns& columns) override {
    return DBImpl::PutEntity(options, column_family, key, columns);
  }
  Status PutEntity(const WriteOptions& options, const Slice& key,
                   const AttributeGroups& attribute_groups) override {
    return DBImpl::PutEntity(options, key, attribute_groups);
  }
  using DBImpl::Merge;
  Status Merge(const WriteOptions& options, ColumnFamilyHandle* column_family,
               const Slice& key, const Slice& value) override {
    return DBImpl::Merge(options, column_family, key, value);
  }
  using DBImpl::Delete;
  Status Delete(const WriteOptions& options, ColumnFamilyHandle* column_family,
                const Slice& key) override {
    return DBImpl::Delete(options, column_family, key);
  }
  using DBImpl::SingleDelete;
  Status SingleDelete(const WriteOptions& options,
                      ColumnFamilyHandle* column_family,
                      const Slice& key) override {
    return DBImpl::SingleDelete(options, column_family, key);
  }
  Status Write(const WriteOptions& options, WriteBatch* updates) override {
    return DBImpl::Write(options, updates);
  }

  // It switches memtables with the primary SwitchMemtable(), which a tail
  // reader does not use.
  Status IngestWriteBatchWithIndex(
      const WriteOptions& /*options*/,
      std::shared_ptr<WriteBatchWithIndex> /*wbwi*/) override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }

  // A tail reader never flushes: its memtables hold data that the writer
  // flushes.
  using DBImplSecondary::Flush;
  Status Flush(const FlushOptions& /*options*/,
               const std::vector<ColumnFamilyHandle*>& /*cfs*/) override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }
  Status WaitForCompact(
      const WaitForCompactOptions& wait_for_compact_options) override {
    if (wait_for_compact_options.flush) {
      return Status::NotSupported("Not supported in tail reader mode.");
    }
    return DBImplFollower::WaitForCompact(wait_for_compact_options);
  }

  // Seals at a fence like the writer, but never flushes. wait_for_install
  // returns NotSupported.
  Status SealAtFence(const SealAtFenceOptions& options,
                     const FenceToken& token) override;

  // The writer state comes only from the open.
  Status TryCatchUpWithPrimary() override {
    return Status::NotSupported("Not supported in tail reader mode.");
  }

  // A tail reader holds data that is only in its memtables, and its files are
  // links to the writer's: a checkpoint or backup of it would miss the
  // memtable data. Take checkpoints and backups on the writer. These calls
  // back Checkpoint and BackupEngine.
  Status GetLiveFiles(std::vector<std::string>& /*files*/,
                      uint64_t* /*manifest_file_size*/,
                      bool /*flush_memtable*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }
  Status GetLiveFilesStorageInfo(
      const LiveFilesStorageInfoOptions& /*opts*/,
      std::vector<LiveFileStorageInfo>* /*files*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }
  Status GetLiveFilesChecksumInfo(
      FileChecksumList* /*checksum_list*/) override {
    return Status::NotSupported(
        "Not supported in tail reader mode; take checkpoints and backups on "
        "the writer");
  }

  // Snapshots are not supported on a tail reader.
  const Snapshot* GetSnapshot() override { return nullptr; }

  // Checks the options of DB::OpenAsTailReader(), before the open.
  static Status ValidateOptions(
      const DBOptions& db_options,
      const std::vector<ColumnFamilyDescriptor>& column_families);

  // Returns the column family options that a tail reader runs with: the write
  // stops on the writer's L0 files and compaction debt are off (the reader
  // cannot change them), max_write_buffer_number comes from
  // tail_reader_max_immutable_memtables, and no memtable history is kept.
  static ColumnFamilyOptions SanitizeCfOptions(const DBOptions& db_options,
                                               ColumnFamilyOptions cf_options);

  // Checks the recovered writer state and starts the reader sequence
  // numbers. See DB::OpenAsTailReader(). REQUIRES: mutex held.
  Status FinishOpen();

 protected:
  Status SwitchMemtableForSeal(ColumnFamilyData* cfd,
                               WriteContext* write_context,
                               bool finish_now) override;
  void FinishSealSwitches() override;

 private:
  // Takes the write stop when a column family has
  // tail_reader_max_immutable_memtables immutable memtables or the memtables
  // use tail_reader_memtable_budget_bytes or more, and releases it otherwise.
  // Runs at each seal. REQUIRES: mutex held.
  void UpdateWriteStop();
};

}  // namespace ROCKSDB_NAMESPACE
