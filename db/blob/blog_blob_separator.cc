//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blog_blob_separator.h"

#include <cassert>
#include <limits>
#include <utility>
#include <vector>

#include "db/blob/blob_index.h"
#include "db/column_family.h"
#include "db/wal_writer.h"
#include "db/wide/wide_column_serialization.h"
#include "db/write_batch_internal.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool IsSeparable(const Slice& value, uint64_t min_blob_size) {
  return !value.empty() && value.size() >= min_blob_size;
}

// Finds whether a batch holds a value that a column family separates, as
// judged by `min_blob_size_for(column_family_id)` (the maximum value: none).
// Stops at the first such value.
template <typename MinBlobSizeFn>
class SeparableValueScanner : public WriteBatch::Handler {
 public:
  explicit SeparableValueScanner(MinBlobSizeFn min_blob_size_for)
      : min_blob_size_for_(std::move(min_blob_size_for)) {}

  bool found() const { return found_; }

  bool Continue() override { return !found_; }

  Status PutCF(uint32_t column_family_id, const Slice& /*key*/,
               const Slice& value) override {
    found_ = found_ || IsSeparable(value, min_blob_size_for_(column_family_id));
    return Status::OK();
  }

  Status PutEntityCF(uint32_t column_family_id, const Slice& /*key*/,
                     const Slice& entity) override {
    const uint64_t min_blob_size = min_blob_size_for_(column_family_id);
    // Cheap bound before deserializing: no column value is larger than the
    // whole entity.
    if (!IsSeparable(entity, min_blob_size)) {
      return Status::OK();
    }
    WideColumns columns;
    std::vector<std::pair<size_t, BlobIndex>> blob_columns;
    // Contents that do not decode, or already reference blob files, are
    // applied as written.
    if (!WideColumnSerialization::Deserialize(entity, columns, &blob_columns)
             .ok() ||
        !blob_columns.empty()) {
      return Status::OK();
    }
    for (const WideColumn& column : columns) {
      if (IsSeparable(column.value(), min_blob_size)) {
        found_ = true;
        break;
      }
    }
    return Status::OK();
  }

  Status TimedPutCF(uint32_t, const Slice&, const Slice&, uint64_t) override {
    return Status::OK();
  }
  Status DeleteCF(uint32_t, const Slice&) override { return Status::OK(); }
  Status SingleDeleteCF(uint32_t, const Slice&) override {
    return Status::OK();
  }
  Status DeleteRangeCF(uint32_t, const Slice&, const Slice&) override {
    return Status::OK();
  }
  Status MergeCF(uint32_t, const Slice&, const Slice&) override {
    return Status::OK();
  }
  Status PutBlobIndexCF(uint32_t, const Slice&, const Slice&) override {
    return Status::OK();
  }
  void LogData(const Slice&) override {}
  Status MarkBeginPrepare(bool) override { return Status::OK(); }
  Status MarkEndPrepare(const Slice&) override { return Status::OK(); }
  Status MarkCommit(const Slice&) override { return Status::OK(); }
  Status MarkCommitWithTimestamp(const Slice&, const Slice&) override {
    return Status::OK();
  }
  Status MarkRollback(const Slice&) override { return Status::OK(); }
  Status MarkNoop(bool) override { return Status::OK(); }

 private:
  MinBlobSizeFn min_blob_size_for_;
  bool found_ = false;
};

template <typename MinBlobSizeFn>
bool FindSeparableValue(const WriteBatch& batch,
                        MinBlobSizeFn min_blob_size_for) {
  if (!batch.HasPut() && !batch.HasPutEntity()) {
    return false;
  }
  SeparableValueScanner<MinBlobSizeFn> scanner(std::move(min_blob_size_for));
  return batch.Iterate(&scanner).ok() && scanner.found();
}

}  // namespace

// Copies every record of the input batch into the output batch, separating
// qualifying Put and PutEntity values on the way.
class BlogBlobSeparator::Transformer : public WriteBatch::Handler {
 public:
  Transformer(BlogBlobSeparator* separator, WriteBatch* output)
      : separator_(separator), output_(output) {}

  bool transformed() const { return transformed_; }
  // The first failure of a handler that returns no Status, or OK.
  Status TakeStatus() { return std::move(status_); }

  Status PutCF(uint32_t column_family_id, const Slice& key,
               const Slice& value) override {
    bool separated = false;
    Status s = separator_->AppendPut(output_, column_family_id, key, value,
                                     &separated);
    transformed_ |= separated;
    return s;
  }

  Status PutEntityCF(uint32_t column_family_id, const Slice& key,
                     const Slice& entity) override {
    WideColumns columns;
    std::vector<std::pair<size_t, BlobIndex>> blob_columns;
    if (!WideColumnSerialization::Deserialize(entity, columns, &blob_columns)
             .ok() ||
        !blob_columns.empty()) {
      return WriteBatchInternal::PutEntitySerialized(output_, column_family_id,
                                                     key, entity);
    }
    bool separated = false;
    Status s = separator_->AppendEntity(output_, column_family_id, key, columns,
                                        &separated);
    transformed_ |= separated;
    return s;
  }

  Status TimedPutCF(uint32_t column_family_id, const Slice& key,
                    const Slice& value, uint64_t write_time) override {
    return WriteBatchInternal::TimedPut(output_, column_family_id, key, value,
                                        write_time);
  }

  Status DeleteCF(uint32_t column_family_id, const Slice& key) override {
    return WriteBatchInternal::Delete(output_, column_family_id, key);
  }

  Status SingleDeleteCF(uint32_t column_family_id, const Slice& key) override {
    return WriteBatchInternal::SingleDelete(output_, column_family_id, key);
  }

  Status DeleteRangeCF(uint32_t column_family_id, const Slice& begin_key,
                       const Slice& end_key) override {
    return WriteBatchInternal::DeleteRange(output_, column_family_id, begin_key,
                                           end_key);
  }

  Status MergeCF(uint32_t column_family_id, const Slice& key,
                 const Slice& value) override {
    return WriteBatchInternal::Merge(output_, column_family_id, key, value);
  }

  Status PutBlobIndexCF(uint32_t column_family_id, const Slice& key,
                        const Slice& value) override {
    return WriteBatchInternal::PutBlobIndex(output_, column_family_id, key,
                                            value);
  }

  void LogData(const Slice& blob) override {
    // LogData() returns no Status: keep the first failure for TakeStatus().
    status_.UpdateIfOk(output_->PutLogData(blob));
  }

  // Batches carrying transaction markers are never separated (see
  // DBImpl::PrepareBlogBlobWrite()).
  Status MarkBeginPrepare(bool) override { return Unexpected(); }
  Status MarkEndPrepare(const Slice&) override { return Unexpected(); }
  Status MarkCommit(const Slice&) override { return Unexpected(); }
  Status MarkCommitWithTimestamp(const Slice&, const Slice&) override {
    return Unexpected();
  }
  Status MarkRollback(const Slice&) override { return Unexpected(); }
  Status MarkNoop(bool /*empty_batch*/) override {
    return WriteBatchInternal::InsertNoop(output_);
  }

 private:
  static Status Unexpected() {
    assert(false);
    return Status::NotSupported(
        "Transaction markers in a batch with separated values");
  }

  BlogBlobSeparator* const separator_;
  WriteBatch* const output_;
  Status status_;
  bool transformed_ = false;
};

BlogBlobSeparator::BlogBlobSeparator(WalWriter* wal_writer,
                                     const WriteOptions& write_options,
                                     ColumnFamilySet* column_families,
                                     DBImpl* db)
    : wal_writer_(wal_writer),
      write_options_(write_options),
      column_families_(column_families),
      db_(db) {
  assert(wal_writer_ != nullptr);
  assert(wal_writer_->SupportsBlobRecords());
  assert(column_families_ != nullptr);
  assert(db_ != nullptr);
}

bool BlogBlobSeparator::MayHaveSeparableValue(const WriteBatch& batch,
                                              uint64_t min_blob_size_bound) {
  return FindSeparableValue(
      batch, [min_blob_size_bound](uint32_t /*column_family_id*/) {
        return min_blob_size_bound;
      });
}

bool BlogBlobSeparator::HasSeparableValue(const WriteBatch& batch) {
  return FindSeparableValue(batch, [this](uint32_t column_family_id) {
    ColumnFamilyData* cfd = nullptr;
    const BlogBlobColumnFamilySettings* settings =
        GetSettings(column_family_id, &cfd);
    return settings != nullptr ? settings->min_blob_size
                               : std::numeric_limits<uint64_t>::max();
  });
}

const BlogBlobColumnFamilySettings* BlogBlobSeparator::GetSettings(
    uint32_t column_family_id, ColumnFamilyData** column_family) {
  if (!has_cached_settings_ || cached_cf_id_ != column_family_id) {
    ColumnFamilyData* const cfd =
        column_families_->GetColumnFamily(column_family_id);
    cached_settings_ = cfd == nullptr || cfd->IsDropped()
                           ? nullptr
                           : cfd->GetBlogBlobSettings(db_);
    cached_cfd_ = cfd;
    cached_cf_id_ = column_family_id;
    has_cached_settings_ = true;
  }
  *column_family = cached_cfd_;
  return cached_settings_;
}

Status BlogBlobSeparator::WriteBlob(
    ColumnFamilyData* cfd, const BlogBlobColumnFamilySettings& settings,
    const Slice& value, std::string* blob_index) {
  if (!preamble_started_) {
    io_status_ = wal_writer_->AddPreambleStartRecord(write_options_);
    if (!io_status_.ok()) {
      return io_status_;
    }
    preamble_started_ = true;
  }

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;
  CompressionType compression_type = kNoCompression;
  io_status_ = wal_writer_->AddBlobRecord(
      write_options_, value, settings.compressor, settings.working_area,
      &blob_offset, &blob_size, &compression_type);
  TEST_SYNC_POINT_CALLBACK("BlogBlobSeparator::WriteBlob:AfterAddBlobRecord",
                           &io_status_);
  if (!io_status_.ok()) {
    return io_status_;
  }
  ++blob_count_;
  BlobIndex::EncodeBlob(blob_index, wal_writer_->get_log_number(), blob_offset,
                        blob_size, compression_type);
  // Memtables switch only between write groups, so the group inserts into
  // this one.
  cfd->mem()->MarkReferencesBlogFiles();
  return Status::OK();
}

Status BlogBlobSeparator::AppendPut(WriteBatch* batch,
                                    uint32_t column_family_id, const Slice& key,
                                    const Slice& value, bool* separated) {
  *separated = false;
  ColumnFamilyData* cfd = nullptr;
  const BlogBlobColumnFamilySettings* settings =
      GetSettings(column_family_id, &cfd);
  if (settings == nullptr || !IsSeparable(value, settings->min_blob_size)) {
    return WriteBatchInternal::Put(batch, column_family_id, key, value);
  }
  Status s = WriteBlob(cfd, *settings, value, &blob_index_buf_);
  if (!s.ok()) {
    return s;
  }
  *separated = true;
  return WriteBatchInternal::PutBlobIndex(batch, column_family_id, key,
                                          blob_index_buf_);
}

Status BlogBlobSeparator::AppendEntity(WriteBatch* batch,
                                       uint32_t column_family_id,
                                       const Slice& key,
                                       const WideColumns& columns,
                                       bool* separated) {
  *separated = false;
  std::vector<std::pair<size_t, BlobIndex>> blob_columns;
  ColumnFamilyData* cfd = nullptr;
  const BlogBlobColumnFamilySettings* settings =
      GetSettings(column_family_id, &cfd);
  if (settings != nullptr) {
    for (size_t i = 0; i < columns.size(); ++i) {
      if (!IsSeparable(columns[i].value(), settings->min_blob_size)) {
        continue;
      }
      Status s =
          WriteBlob(cfd, *settings, columns[i].value(), &blob_index_buf_);
      if (!s.ok()) {
        return s;
      }
      BlobIndex blob_index;
      s = blob_index.DecodeFrom(blob_index_buf_);
      if (!s.ok()) {
        return s;
      }
      blob_columns.emplace_back(i, blob_index);
    }
  }

  entity_buf_.clear();
  Status s;
  if (blob_columns.empty()) {
    s = WideColumnSerialization::Serialize(columns, entity_buf_);
  } else {
    s = WideColumnSerialization::SerializeV2(columns, blob_columns,
                                             entity_buf_);
    *separated = true;
  }
  if (!s.ok()) {
    return s;
  }
  return WriteBatchInternal::PutEntitySerialized(batch, column_family_id, key,
                                                 entity_buf_);
}

Status BlogBlobSeparator::AppendDeferredOps(const DeferredWriteOps& ops,
                                            WriteBatch* batch) {
  assert(batch != nullptr);
  Status s;
  for (const DeferredWriteOps::Op& op : ops.ops) {
    bool separated = false;
    if (op.is_entity) {
      s = AppendEntity(batch, op.column_family_id, op.key, op.sorted_columns,
                       &separated);
    } else {
      s = AppendPut(batch, op.column_family_id, op.key, op.value, &separated);
    }
    if (!s.ok()) {
      break;
    }
  }
  return s;
}

Status BlogBlobSeparator::TransformBatch(const WriteBatch& input,
                                         WriteBatch* output,
                                         bool* transformed) {
  assert(output != nullptr);
  assert(output->Count() == 0);
  assert(transformed != nullptr);
  TEST_SYNC_POINT("BlogBlobSeparator::TransformBatch");
  Transformer transformer(this, output);
  Status s = input.Iterate(&transformer);
  s.UpdateIfOk(transformer.TakeStatus());
  *transformed = s.ok() && transformer.transformed();
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
