//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "db/deferred_write_ops.h"
#include "rocksdb/io_status.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "rocksdb/write_batch.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class ColumnFamilySet;
class DBImpl;
class WalWriter;
struct BlogBlobColumnFamilySettings;

// Per-writer state of a write whose large values the write-group leader may
// separate into the WAL. Owned by the writing thread for the duration of its
// write.
struct BlogBlobWriteRequest {
  // Non-null: the writer's batch is empty and is built from these ops.
  const DeferredWriteOps* deferred_ops = nullptr;
  // Holds the writer's rewritten batch when some of its values are separated.
  // A pointer keeps this struct small: DBImpl::WriteImpl() holds an empty
  // std::optional of it on every write, whose storage may be zero-filled.
  std::unique_ptr<WriteBatch> rewritten_batch;
};

// Writes the large values of one write group into the active WAL as one blob
// preamble and builds the batches that reference them through BlobIndex
// entries carrying the WAL's file number. Used only by the write-group leader,
// after PreprocessWrite() selected the WAL and the group's WAL write wrote the
// records due before the group's WriteBatch (DBImpl::WriteWalRecordPrologue()),
// and before that batch is appended to it. A preamble is started lazily, so a
// group with nothing to separate writes nothing.
//
// Values are written to the WAL straight from the memory of the batch or the
// deferred op holding them; only keys, BlobIndex entries and small values are
// copied into the batch built.
class BlogBlobSeparator {
 public:
  // Per-column-family settings come from
  // ColumnFamilyData::GetBlogBlobSettings() of the column families in
  // `column_families`, with `db` passed through.
  BlogBlobSeparator(WalWriter* wal_writer, const WriteOptions& write_options,
                    ColumnFamilySet* column_families, DBImpl* db);

  // Appends `ops` to `batch`, separating qualifying values.
  Status AppendDeferredOps(const DeferredWriteOps& ops, WriteBatch* batch);

  // Whether `batch` holds a value that TransformBatch() would separate.
  // Stops at the first such value and copies nothing. False for a batch that
  // cannot be iterated.
  bool HasSeparableValue(const WriteBatch& batch);

  // Iterates `input` once, separating qualifying Put and PutEntity values and
  // copying everything else, including entities that do not decode, into
  // `output`, which must be empty. Sets `*transformed` to whether any value
  // was separated; if not, `output` is a copy of `input`. A value the
  // compressor leaves uncompressed is written as an uncompressed blob record.
  // Returns non-OK only for a WAL I/O error or a fatal compressor error (see
  // io_status()), or for a batch it cannot iterate; for the latter the caller
  // applies `input` unchanged.
  Status TransformBatch(const WriteBatch& input, WriteBatch* output,
                        bool* transformed);

  uint64_t blob_count() const { return blob_count_; }
  // The first WAL I/O error or fatal compressor error, if any; the Status
  // returned by the call that hit it carries less detail.
  const IOStatus& io_status() const { return io_status_; }

  // Whether `batch` may hold a value that a column family separates, judged
  // against `min_blob_size_bound`, the smallest min_blob_size of any column
  // family that separates values. Stops at the first such value, so it does
  // not validate the whole batch. A cheap pre-check outside the write group.
  static bool MayHaveSeparableValue(const WriteBatch& batch,
                                    uint64_t min_blob_size_bound);

 private:
  class Transformer;

  // Sets `*column_family` to the column family `column_family_id` (null if
  // none).
  const BlogBlobColumnFamilySettings* GetSettings(
      uint32_t column_family_id, ColumnFamilyData** column_family);
  // Writes `value` as a blob record and encodes its BlobIndex into
  // `blob_index`. `cfd` is the column family of the entry, whose memtable the
  // write group inserts into, and `settings` its settings.
  Status WriteBlob(ColumnFamilyData* cfd,
                   const BlogBlobColumnFamilySettings& settings,
                   const Slice& value, std::string* blob_index);
  Status AppendPut(WriteBatch* batch, uint32_t column_family_id,
                   const Slice& key, const Slice& value, bool* separated);
  // `columns` must be sorted by name.
  Status AppendEntity(WriteBatch* batch, uint32_t column_family_id,
                      const Slice& key, const WideColumns& columns,
                      bool* separated);

  WalWriter* const wal_writer_;
  const WriteOptions& write_options_;
  ColumnFamilySet* const column_families_;
  DBImpl* const db_;
  IOStatus io_status_;
  uint64_t blob_count_ = 0;
  bool preamble_started_ = false;
  uint32_t cached_cf_id_ = 0;
  bool has_cached_settings_ = false;
  const BlogBlobColumnFamilySettings* cached_settings_ = nullptr;
  // The column family of `cached_settings_` while they are non-null.
  ColumnFamilyData* cached_cfd_ = nullptr;
  std::string blob_index_buf_;
  std::string entity_buf_;
};

}  // namespace ROCKSDB_NAMESPACE
