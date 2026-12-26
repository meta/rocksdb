//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blob_file_reader.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cinttypes>
#include <cstddef>
#include <limits>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "db/blob/blob_contents.h"
#include "db/blob/blob_gen2_format.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/blob/blob_relocation_file.h"
#include "db/blob/same_file_blob_reader.h"
#include "db/dbformat.h"
#include "db/version_edit.h"
#include "file/file_prefetch_buffer.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "logging/logging.h"
#include "memory/memory_allocator_impl.h"
#include "monitoring/perf_context_imp.h"
#include "monitoring/perf_step_timer.h"
#include "monitoring/statistics_impl.h"
#include "options/cf_options.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/embedded_blob_sst.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "table/multiget_context.h"
#include "table/table_builder.h"
#include "table/table_reader.h"
#include "test_util/sync_point.h"
#include "util/aligned_buffer.h"
#include "util/cast_util.h"
#include "util/compression.h"
#include "util/crc32c.h"
#include "util/stop_watch.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// Checks that `blob_index` is a valid indirect index whose stored payload can
// be in a relocation file, and that an uncompressed range fits in the value.
// Returns Corruption for bad metadata or for a range of a compressed value (as
// in base RocksDB), and InvalidArgument for an out-of-bounds range.
Status ValidateRelocationBlobReadRequest(const BlobIndex& blob_index,
                                         uint64_t range_offset,
                                         size_t range_length) {
  if (!blob_index.IsIndirect()) {
    return Status::Corruption("Invalid stable blob relocation lookup");
  }
  Status status = blob_index.Validate();
  if (!status.ok()) {
    return status;
  }
  if (blob_index.size() > kMaxSimpleGen2BlobPayloadSize ||
      !CompressionTypeSupported(blob_index.compression())) {
    return Status::Corruption("Unsupported blob relocation payload");
  }
  if (range_length != kWholeBlobLength &&
      blob_index.compression() != kNoCompression) {
    // As in base RocksDB, a range of a compressed value is not supported.
    return Status::Corruption("Cannot range-read a compressed blob");
  }
  if (range_length != kWholeBlobLength &&
      (range_offset > blob_index.size() ||
       range_length > blob_index.size() - range_offset)) {
    return Status::InvalidArgument("Blob relocation range is out of bounds");
  }
  return Status::OK();
}

// The first part of the record checks of a value that indirect blob GC moves
// out of a normal blob file: decodes `header` (BlobLogRecord::kHeaderSize
// bytes) into `*record` and checks its CRC, then checks that the record's key
// size and value size are the ones the reference metadata gives. A size that
// differs with a good header CRC sets `*metadata_mismatch`.
Status CheckRelocatedRecordHeader(const Slice& header, uint64_t user_key_size,
                                  uint64_t stored_value_size,
                                  BlobLogRecord* record,
                                  bool* metadata_mismatch) {
  Status status = record->DecodeHeaderFrom(header);
  if (!status.ok()) {
    return status;
  }
  if (record->key_size != user_key_size ||
      record->value_size != stored_value_size) {
    *metadata_mismatch = true;
    return Status::Corruption(
        "Blob reference metadata does not match the blob record");
  }
  return Status::OK();
}

// The second part: the record's blob CRC covers the key and the value. It is
// built from `key_crc32c`, the CRC of the key, and `value_crc32c`, the CRC of
// the value, so the value is hashed only once.
Status CheckRelocatedRecordBlobCrc(const BlobLogRecord& record,
                                   uint32_t key_crc32c, uint32_t value_crc32c) {
  const uint32_t blob_crc = crc32c::Mask(
      crc32c::Crc32cCombine(key_crc32c, value_crc32c, record.value_size));
  return blob_crc == record.blob_crc
             ? Status::OK()
             : Status::Corruption("Blob CRC mismatch while relocating blob");
}

}  // namespace

Status BlobFileReader::Create(
    const ImmutableOptions& immutable_options, const ReadOptions& read_options,
    const FileOptions& file_options, uint32_t column_family_id,
    HistogramImpl* blob_file_read_hist, uint64_t blob_file_number,
    const std::shared_ptr<IOTracer>& io_tracer, bool skip_footer_validation,
    std::unique_ptr<BlobFileReader>* blob_file_reader) {
  assert(blob_file_reader);
  assert(!*blob_file_reader);

  uint64_t file_size = 0;
  std::unique_ptr<RandomAccessFileReader> file_reader;

  {
    const Status s =
        OpenFile(immutable_options, file_options, blob_file_read_hist,
                 blob_file_number, io_tracer, &file_size, &file_reader,
                 /*skip_footer_size_check=*/skip_footer_validation,
                 /*is_relocation_file=*/false);
    if (!s.ok()) {
      return s;
    }
  }

  assert(file_reader);

  Statistics* const statistics = immutable_options.stats;

  CompressionType compression_type = kNoCompression;

  {
    const Status s =
        ReadHeader(file_reader.get(), read_options, column_family_id,
                   statistics, &compression_type);
    if (!s.ok()) {
      return s;
    }
  }

  if (!skip_footer_validation) {
    const Status s =
        ReadFooter(file_reader.get(), read_options, file_size, statistics);
    if (!s.ok()) {
      return s;
    }
  }

  std::shared_ptr<Decompressor> decompressor;
  if (compression_type != kNoCompression) {
    // The blob format has always used compression format 2
    decompressor = GetBuiltinV2CompressionManager()->GetDecompressorOptimizeFor(
        compression_type);
  }

  blob_file_reader->reset(
      new BlobFileReader(std::move(file_reader), file_size, compression_type,
                         std::move(decompressor), immutable_options.clock,
                         statistics, !skip_footer_validation));

  return Status::OK();
}

Status BlobFileReader::OpenFile(
    const ImmutableOptions& immutable_options, const FileOptions& file_opts,
    HistogramImpl* blob_file_read_hist, uint64_t blob_file_number,
    const std::shared_ptr<IOTracer>& io_tracer, uint64_t* file_size,
    std::unique_ptr<RandomAccessFileReader>* file_reader,
    bool skip_footer_size_check, bool is_relocation_file) {
  assert(file_size);
  assert(file_reader);

  const auto& cf_paths = immutable_options.cf_paths;
  assert(!cf_paths.empty());

  const std::string blob_file_path =
      BlobFileName(cf_paths.front().path, blob_file_number);

  FileSystem* const fs = immutable_options.fs.get();
  assert(fs);

  constexpr IODebugContext* dbg = nullptr;

  std::unique_ptr<FSRandomAccessFile> file;
  FileOptions reader_file_opts = file_opts;

  if (skip_footer_size_check && !is_relocation_file &&
      reader_file_opts.use_direct_reads) {
    reader_file_opts.use_direct_reads = false;
  }

  {
    TEST_SYNC_POINT("BlobFileReader::OpenFile:NewRandomAccessFile");

    const Status s =
        fs->NewRandomAccessFile(blob_file_path, reader_file_opts, &file, dbg);
    if (!s.ok()) {
      return s;
    }
  }

  assert(file);

  {
    Status s = GetFileSizeFromOpenFileOrPath(
        file.get(), fs, blob_file_path, file_size, dbg,
        FileSizeFallback::kNotSupportedOnly,
        []() { TEST_SYNC_POINT("BlobFileReader::OpenFile:GetFileSize"); });
    if (!s.ok()) {
      return s;
    }
  }

  if (is_relocation_file &&
      *file_size < kBlobRelocationFilePrefixSize + Footer::kMinEncodedLength) {
    return Status::Corruption("Malformed blob relocation file");
  }
  if (!is_relocation_file && !skip_footer_size_check &&
      *file_size < BlobLogHeader::kSize + BlobLogFooter::kSize) {
    return Status::Corruption("Malformed blob file");
  }
  if (!is_relocation_file && skip_footer_size_check &&
      *file_size < BlobLogHeader::kSize) {
    return Status::Corruption("Malformed blob file");
  }

  if (immutable_options.advise_random_on_open) {
    file->Hint(FSRandomAccessFile::kRandom);
  }

  file_reader->reset(new RandomAccessFileReader(
      std::move(file), blob_file_path, immutable_options.clock, io_tracer,
      immutable_options.stats, BLOB_DB_BLOB_FILE_READ_MICROS,
      blob_file_read_hist, immutable_options.rate_limiter.get(),
      immutable_options.listeners));

  return Status::OK();
}

Status BlobFileReader::ReadHeader(const RandomAccessFileReader* file_reader,
                                  const ReadOptions& read_options,
                                  uint32_t column_family_id,
                                  Statistics* statistics,
                                  CompressionType* compression_type) {
  assert(file_reader);
  assert(compression_type);

  Slice header_slice;
  Buffer buf;
  AlignedBuffer direct_io_buffer;

  {
    TEST_SYNC_POINT("BlobFileReader::ReadHeader:ReadFromFile");

    constexpr uint64_t read_offset = 0;
    constexpr size_t read_size = BlobLogHeader::kSize;

    const Status s =
        ReadFromFile(file_reader, read_options, read_offset, read_size,
                     statistics, &header_slice, &buf, &direct_io_buffer);
    if (!s.ok()) {
      return s;
    }

    TEST_SYNC_POINT_CALLBACK("BlobFileReader::ReadHeader:TamperWithResult",
                             &header_slice);
  }

  BlobLogHeader header;

  {
    const Status s = header.DecodeFrom(header_slice);
    if (!s.ok()) {
      return s;
    }
  }

  constexpr ExpirationRange no_expiration_range;

  if (header.has_ttl || header.expiration_range != no_expiration_range) {
    return Status::Corruption("Unexpected TTL blob file");
  }

  if (header.column_family_id != column_family_id) {
    return Status::Corruption("Column family ID mismatch");
  }

  *compression_type = header.compression;

  return Status::OK();
}

Status BlobFileReader::ReadFooter(const RandomAccessFileReader* file_reader,
                                  const ReadOptions& read_options,
                                  uint64_t file_size, Statistics* statistics) {
  assert(file_size >= BlobLogHeader::kSize + BlobLogFooter::kSize);
  assert(file_reader);

  Slice footer_slice;
  Buffer buf;
  AlignedBuffer direct_io_buffer;

  {
    TEST_SYNC_POINT("BlobFileReader::ReadFooter:ReadFromFile");

    const uint64_t read_offset = file_size - BlobLogFooter::kSize;
    constexpr size_t read_size = BlobLogFooter::kSize;

    const Status s =
        ReadFromFile(file_reader, read_options, read_offset, read_size,
                     statistics, &footer_slice, &buf, &direct_io_buffer);
    if (!s.ok()) {
      return s;
    }

    TEST_SYNC_POINT_CALLBACK("BlobFileReader::ReadFooter:TamperWithResult",
                             &footer_slice);
  }

  BlobLogFooter footer;

  {
    const Status s = footer.DecodeFrom(footer_slice);
    if (!s.ok()) {
      return s;
    }
  }

  constexpr ExpirationRange no_expiration_range;

  if (footer.expiration_range != no_expiration_range) {
    return Status::Corruption("Unexpected TTL blob file");
  }

  return Status::OK();
}

Status BlobFileReader::ReadFromFile(const RandomAccessFileReader* file_reader,
                                    const ReadOptions& read_options,
                                    uint64_t read_offset, size_t read_size,
                                    Statistics* statistics, Slice* slice,
                                    Buffer* buf,
                                    AlignedBuffer* direct_io_buffer) {
  assert(slice);
  assert(buf);
  assert(direct_io_buffer);

  assert(file_reader);

  RecordTick(statistics, BLOB_DB_BLOB_FILE_BYTES_READ, read_size);

  Status s;

  IOOptions io_options;
  IODebugContext dbg;
  s = file_reader->PrepareIOOptions(read_options, io_options, &dbg);
  if (!s.ok()) {
    return s;
  }

  FSReadRequest read_req;
  read_req.offset = read_offset;
  read_req.len = read_size;
  if (file_reader->use_direct_io()) {
    read_req.scratch = nullptr;
    AlignedBufferAllocationContext direct_io_context{direct_io_buffer};
    file_reader->Read(io_options, &read_req, &direct_io_context, &dbg);
  } else {
    buf->reset(new char[read_size]);
    read_req.scratch = buf->get();
    file_reader->Read(io_options, &read_req, nullptr, &dbg);
  }
  s = std::move(read_req.status);

  if (!s.ok()) {
    return s;
  }
  *slice = read_req.result;

  if (slice->size() != read_size) {
    return Status::Corruption("Incomplete blob read from " +
                              file_reader->file_name() + " at offset " +
                              std::to_string(read_offset) + ": expected " +
                              std::to_string(read_size) + " bytes, got " +
                              std::to_string(slice->size()));
  }

  return Status::OK();
}

BlobFileReader::BlobFileReader(
    std::unique_ptr<RandomAccessFileReader>&& file_reader, uint64_t file_size,
    CompressionType compression_type,
    std::shared_ptr<Decompressor> decompressor, SystemClock* clock,
    Statistics* statistics, bool has_footer)
    : file_reader_(std::move(file_reader)),
      file_size_(file_size),
      compression_type_(compression_type),
      decompressor_(std::move(decompressor)),
      clock_(clock),
      statistics_(statistics),
      has_footer_(has_footer) {
  assert(file_reader_);
}

BlobFileReader::BlobFileReader(
    std::unique_ptr<BlobRelocationFileReader> relocation)
    : file_size_(relocation->file_size()),
      compression_type_(kNoCompression),
      clock_(nullptr),
      statistics_(nullptr),
      has_footer_(true),
      relocation_(std::move(relocation)) {}

BlobFileReader::~BlobFileReader() = default;

Status BlobFileReader::GetBlob(
    const ReadOptions& read_options, const Slice& user_key, uint64_t offset,
    uint64_t value_size, CompressionType compression_type,
    FilePrefetchBuffer* prefetch_buffer, MemoryAllocator* allocator,
    std::unique_ptr<BlobContents>* result, uint64_t* bytes_read) const {
  assert(result);

  const uint64_t key_size = user_key.size();

  if (!IsValidBlobOffset(offset, key_size, value_size, file_size_,
                         has_footer_)) {
    return Status::Corruption(
        "Invalid blob offset " + std::to_string(offset) + " for value size " +
        std::to_string(value_size) + " in " + file_reader_->file_name() +
        " (file size " + std::to_string(file_size_) + ")");
  }

  if (compression_type != compression_type_) {
    return Status::Corruption("Compression type mismatch when reading blob");
  }

  // Note: if verify_checksum is set, we read the entire blob record to be able
  // to perform the verification; otherwise, we just read the blob itself. Since
  // the offset in BlobIndex actually points to the blob value, we need to make
  // an adjustment in the former case.
  const uint64_t adjustment =
      read_options.verify_checksums
          ? BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size)
          : 0;
  assert(offset >= adjustment);

  const uint64_t record_offset = offset - adjustment;
  const uint64_t record_size = value_size + adjustment;

  Slice record_slice;
  Buffer buf;
  AlignedBuffer direct_io_buffer;

  bool prefetched = false;

  if (prefetch_buffer) {
    Status s;
    constexpr bool for_compaction = true;

    IOOptions io_options;
    s = file_reader_->PrepareIOOptions(read_options, io_options);
    if (!s.ok()) {
      return s;
    }
    prefetched = prefetch_buffer->TryReadFromCache(
        io_options, file_reader_.get(), record_offset,
        static_cast<size_t>(record_size), &record_slice, &s, for_compaction,
        nullptr);
    if (!s.ok()) {
      return s;
    }
  }

  if (!prefetched) {
    TEST_SYNC_POINT("BlobFileReader::GetBlob:ReadFromFile");
    PERF_COUNTER_ADD(blob_read_count, 1);
    PERF_COUNTER_ADD(blob_read_byte, record_size);
    PERF_TIMER_GUARD(blob_read_time);
    const Status s =
        ReadFromFile(file_reader_.get(), read_options, record_offset,
                     static_cast<size_t>(record_size), statistics_,
                     &record_slice, &buf, &direct_io_buffer);
    if (!s.ok()) {
      return s;
    }
  }

  TEST_SYNC_POINT_CALLBACK("BlobFileReader::GetBlob:TamperWithResult",
                           &record_slice);

  if (read_options.verify_checksums) {
    const Status s = VerifyBlob(record_slice, user_key, value_size);
    if (!s.ok()) {
      return s;
    }
  }

  const Slice value_slice(record_slice.data() + adjustment, value_size);

  {
    const Status s = UncompressBlobContentsIfNeeded(
        value_slice, compression_type, decompressor_.get(), allocator, clock_,
        statistics_, result);
    if (!s.ok()) {
      return s;
    }
  }

  if (bytes_read) {
    *bytes_read = record_size;
  }

  return Status::OK();
}

Status BlobFileReader::GetBlobRange(const ReadOptions& read_options,
                                    const Slice& user_key, uint64_t offset,
                                    uint64_t value_size, uint64_t range_offset,
                                    size_t range_length,
                                    MemoryAllocator* allocator,
                                    std::unique_ptr<BlobContents>* result,
                                    uint64_t* bytes_read) const {
  assert(result);

  // Partial reads are only meaningful for uncompressed blobs: a strict
  // sub-range of a compressed record cannot be decompressed in isolation.
  // Callers (BlobSource::GetBlobRange) must ensure this; enforce it here too.
  if (compression_type_ != kNoCompression) {
    return Status::Corruption("Cannot range-read a compressed blob");
  }

  const uint64_t key_size = user_key.size();

  // Validate that the full value region is within the file (same check GetBlob
  // performs); this guards the sub-range read below.
  if (!IsValidBlobOffset(offset, key_size, value_size, file_size_,
                         has_footer_)) {
    return Status::Corruption(
        "Invalid blob offset " + std::to_string(offset) + " for value size " +
        std::to_string(value_size) + " in " + file_reader_->file_name() +
        " (file size " + std::to_string(file_size_) + ")");
  }

  // The requested sub-range must lie within the value.
  if (range_offset > value_size || range_length > value_size - range_offset) {
    return Status::InvalidArgument(
        "Blob range [" + std::to_string(range_offset) + ", +" +
        std::to_string(range_length) + ") out of bounds for value size " +
        std::to_string(value_size) + " in " + file_reader_->file_name());
  }

  // Read only the requested bytes, at the value's file position plus the range
  // offset. Unlike GetBlob there is no record-header adjustment (we do not read
  // the key/header) and no whole-record checksum verification (a strict
  // sub-range cannot cover it -- callers that require verification take the
  // full-read path instead).
  const uint64_t read_offset = offset + range_offset;
  const size_t read_size = range_length;

  Slice range_slice;
  Buffer buf;
  AlignedBuffer direct_io_buffer;

  TEST_SYNC_POINT("BlobFileReader::GetBlobRange:ReadFromFile");
  PERF_COUNTER_ADD(blob_read_count, 1);
  PERF_COUNTER_ADD(blob_read_byte, read_size);
  PERF_TIMER_GUARD(blob_read_time);

  {
    const Status s =
        ReadFromFile(file_reader_.get(), read_options, read_offset, read_size,
                     statistics_, &range_slice, &buf, &direct_io_buffer);
    if (!s.ok()) {
      return s;
    }
  }

  TEST_SYNC_POINT_CALLBACK("BlobFileReader::GetBlobRange:TamperWithResult",
                           &range_slice);

  // The blob is uncompressed, so the bytes read are the requested value bytes;
  // copy them into an owned BlobContents (no decompression).
  BlobContentsCreator::Create(result, /*out_charge=*/nullptr, range_slice,
                              kNoCompression, allocator);

  if (bytes_read) {
    *bytes_read = read_size;
  }

  return Status::OK();
}

Status BlobFileReader::StreamStoredBlobForRelocation(
    const ReadOptions& read_options, const BlobIndex& blob_index,
    uint64_t user_key_size, const BlobChunkConsumer& consumer,
    uint32_t* value_crc32c, bool* metadata_mismatch) const {
  if (value_crc32c == nullptr || metadata_mismatch == nullptr) {
    return Status::InvalidArgument("Missing stored-blob stream outputs");
  }
  *metadata_mismatch = false;
  Status status = blob_index.Validate();
  if (!status.ok()) {
    return status;
  }
  if (!blob_index.IsIndirect()) {
    return Status::NotSupported(
        "Stored streaming requires a stable blob index");
  }
  if (relocation_ != nullptr) {
    return Status::InvalidArgument(
        "Normal stored-blob stream used on a relocation file");
  }
  if (blob_index.compression() != compression_type_ ||
      user_key_size >
          std::numeric_limits<uint64_t>::max() - BlobLogRecord::kHeaderSize ||
      !IsValidBlobOffset(blob_index.original_value_offset(), user_key_size,
                         blob_index.size(), file_size_, has_footer_)) {
    // The file size and the file's compression type come from the file, so
    // the reference metadata is what does not match.
    *metadata_mismatch = true;
    return Status::Corruption("Invalid streaming normal blob reference");
  }
  // The record header and the user key come first, so the sizes are checked
  // before any value byte reaches the consumer. The first read holds the header
  // and the start of the key, at most one chunk in total. Nearly every key fits
  // in it. The rest of a larger key is read in chunks and only hashed, so the
  // key size does not change the memory that a stream needs.
  const uint64_t prefix_size = BlobLogRecord::kHeaderSize + user_key_size;
  const uint64_t record_offset =
      blob_index.original_value_offset() - prefix_size;
  const size_t first_read_size = static_cast<size_t>(
      std::min<uint64_t>(prefix_size, kBlobRelocationStreamChunkSize));
  // Count the whole record once, as the batch read does.
  RecordTick(statistics_, BLOB_DB_BLOB_FILE_BYTES_READ,
             prefix_size + blob_index.size());
  PERF_COUNTER_ADD(blob_read_count, 1);
  PERF_COUNTER_ADD(blob_read_byte, prefix_size + blob_index.size());
  PERF_TIMER_GUARD(blob_read_time);
  BlobLogRecord record;
  uint32_t key_crc32c = 0;
  {
    // Free this buffer before the next chunk buffer is allocated.
    Slice first_read;
    Buffer buf;
    AlignedBuffer aligned_buf;
    status = ReadFromFile(file_reader_.get(), read_options, record_offset,
                          first_read_size, /*statistics=*/nullptr, &first_read,
                          &buf, &aligned_buf);
    if (!status.ok()) {
      return status;
    }
    if (first_read.size() != first_read_size) {
      return Status::Corruption("Incomplete blob record prefix");
    }
    status = CheckRelocatedRecordHeader(
        Slice(first_read.data(), BlobLogRecord::kHeaderSize), user_key_size,
        blob_index.size(), &record, metadata_mismatch);
    if (!status.ok()) {
      return status;
    }
    key_crc32c = crc32c::Value(first_read.data() + BlobLogRecord::kHeaderSize,
                               first_read_size - BlobLogRecord::kHeaderSize);
  }
  if (first_read_size < prefix_size) {
    const uint64_t key_rest_size = prefix_size - first_read_size;
    uint32_t key_rest_crc32c = 0;
    status = StreamBlobStoredPayload(
        read_options, file_reader_.get(), record_offset + first_read_size,
        key_rest_size, [](const Slice& /*chunk*/) { return Status::OK(); },
        &key_rest_crc32c);
    if (!status.ok()) {
      return status;
    }
    key_crc32c =
        crc32c::Crc32cCombine(key_crc32c, key_rest_crc32c, key_rest_size);
  }
  uint32_t crc = 0;
  status = StreamBlobStoredPayload(read_options, file_reader_.get(),
                                   blob_index.original_value_offset(),
                                   blob_index.size(), consumer, &crc);
  if (!status.ok()) {
    return status;
  }
  status = CheckRelocatedRecordBlobCrc(record, key_crc32c, crc);
  if (status.ok()) {
    *value_crc32c = crc;
  }
  return status;
}

void BlobFileReader::MultiGetStoredBlobsForRelocation(
    const ReadOptions& read_options, uint64_t coalesce_bytes,
    size_t num_requests, StoredNormalBlobReadRequest* requests,
    uint64_t max_stored_value_size, CoalescedReadBuffers* buffers,
    uint64_t* bytes_read) const {
  if (bytes_read != nullptr) {
    *bytes_read = 0;
  }
  if (num_requests == 0 || requests == nullptr) {
    return;
  }
  if (buffers == nullptr) {
    for (size_t i = 0; i < num_requests; ++i) {
      if (requests[i].status != nullptr) {
        *requests[i].status =
            Status::InvalidArgument("Missing blob GC read buffers");
      }
    }
    return;
  }

  std::vector<size_t> request_indexes;
  std::vector<uint64_t> offsets;
  std::vector<size_t> lengths;
  request_indexes.reserve(num_requests);
  offsets.reserve(num_requests);
  lengths.reserve(num_requests);
  uint64_t total_read_size = 0;
  // The value offset of the previous request (the caller sorts by it) and the
  // end of the previous record that is read.
  uint64_t prev_value_offset = 0;
  uint64_t prev_record_end = 0;
  for (size_t i = 0; i < num_requests; ++i) {
    StoredNormalBlobReadRequest& request = requests[i];
    if (request.status == nullptr) {
      continue;
    }
    Status& request_status = *request.status;
    request_status = Status::OK();
    request.metadata_mismatch = false;
    request.value_crc32c = 0;
    if (request.stored_payload != nullptr) {
      *request.stored_payload = Slice();
    }
    if (relocation_ != nullptr) {
      request_status = Status::InvalidArgument(
          "Normal stored-blob read used on a relocation file");
      continue;
    }
    if (request.stored_value_size > max_stored_value_size) {
      request_status =
          Status::MemoryLimit("Stored blob exceeds relocation read limit");
      continue;
    }
    const uint64_t record_overhead =
        BlobLogRecord::kHeaderSize + request.user_key_size;
    if (request.user_key_size >
            std::numeric_limits<uint64_t>::max() - BlobLogRecord::kHeaderSize ||
        request.stored_value_size >
            std::numeric_limits<size_t>::max() -
                std::min<uint64_t>(record_overhead,
                                   std::numeric_limits<size_t>::max()) ||
        !IsValidBlobOffset(request.offset, request.user_key_size,
                           request.stored_value_size, file_size_,
                           has_footer_)) {
      // The file size comes from the file, so the reference metadata is what
      // does not match.
      request.metadata_mismatch = true;
      request_status =
          Status::Corruption("Invalid stored blob relocation range");
      continue;
    }
    if (request.compression != compression_type_) {
      // The compression type comes from the blob file header.
      request.metadata_mismatch = true;
      request_status =
          Status::Corruption("Compression type mismatch when relocating blob");
      continue;
    }
    // The read covers the whole record: header, user key and value.
    const uint64_t record_offset = request.offset - record_overhead;
    const uint64_t record_size = record_overhead + request.stored_value_size;
    assert(offsets.empty() || prev_value_offset <= request.offset);
    if (!offsets.empty() && request.offset <= prev_value_offset) {
      // A caller error, not bad file data.
      request_status = Status::InvalidArgument(
          "Blob GC read requests are not sorted or repeat an offset");
      continue;
    }
    if (!offsets.empty() && record_offset < prev_record_end) {
      // The requests are sorted by value offset, but the record start comes
      // from the key size in the metadata. A record that starts before the
      // end of the previous record means a wrong key size or value size.
      request.metadata_mismatch = true;
      request_status = Status::Corruption(
          "Blob reference metadata does not match the blob record");
      continue;
    }
    if (record_size > std::numeric_limits<uint64_t>::max() - total_read_size) {
      request_status = Status::Corruption("Stored blob read size overflow");
      continue;
    }
    total_read_size += record_size;
    prev_value_offset = request.offset;
    prev_record_end = record_offset + record_size;
    request_indexes.push_back(i);
    offsets.push_back(record_offset);
    lengths.push_back(static_cast<size_t>(record_size));
  }
  if (request_indexes.empty()) {
    return;
  }

  TEST_SYNC_POINT(
      "BlobFileReader::MultiGetStoredBlobsForRelocation:ReadFromFile");
  std::vector<Slice> results(request_indexes.size());
  std::vector<Status> statuses(request_indexes.size());
  size_t num_reads = 0;
  uint64_t read_bytes = 0;
  {
    PERF_TIMER_GUARD(blob_read_time);
    // Buffer limit: the requested bytes plus at most max_stored_value_size
    // bytes of gaps (see ReadCoalescedRanges()).
    ReadCoalescedRanges(
        read_options, file_reader_.get(), coalesce_bytes, max_stored_value_size,
        total_read_size +
            std::min(max_stored_value_size,
                     std::numeric_limits<uint64_t>::max() - total_read_size),
        request_indexes.size(), offsets.data(), lengths.data(), results.data(),
        statuses.data(), buffers, &num_reads, &read_bytes);
  }
  // Bytes read from the file, merged gaps included.
  RecordTick(statistics_, BLOB_DB_BLOB_FILE_BYTES_READ, read_bytes);
  PERF_COUNTER_ADD(blob_read_count, num_reads);
  PERF_COUNTER_ADD(blob_read_byte, read_bytes);

  TEST_SYNC_POINT_CALLBACK(
      "BlobFileReader::MultiGetStoredBlobsForRelocation:TamperWithResult",
      &statuses);
  uint64_t successful_bytes = 0;
  for (size_t i = 0; i < request_indexes.size(); ++i) {
    StoredNormalBlobReadRequest& request = requests[request_indexes[i]];
    assert(request.status != nullptr);
    Status& request_status = *request.status;
    request_status = statuses[i];
    if (!request_status.ok()) {
      continue;
    }
    const Slice& record_bytes = results[i];
    const size_t key_size = static_cast<size_t>(request.user_key_size);
    BlobLogRecord record;
    request_status = CheckRelocatedRecordHeader(
        Slice(record_bytes.data(), BlobLogRecord::kHeaderSize),
        request.user_key_size, request.stored_value_size, &record,
        &request.metadata_mismatch);
    if (!request_status.ok()) {
      continue;
    }
    const Slice key(record_bytes.data() + BlobLogRecord::kHeaderSize, key_size);
    const Slice stored(key.data() + key_size,
                       static_cast<size_t>(request.stored_value_size));
    const uint32_t value_crc32c = crc32c::Value(stored.data(), stored.size());
    request_status = CheckRelocatedRecordBlobCrc(
        record, crc32c::Value(key.data(), key.size()), value_crc32c);
    if (!request_status.ok()) {
      continue;
    }
    request.value_crc32c = value_crc32c;
    if (request.stored_payload != nullptr) {
      *request.stored_payload = stored;
    }
    successful_bytes += stored.size();
  }
  if (bytes_read != nullptr) {
    *bytes_read = successful_bytes;
  }
}

void BlobFileReader::MultiGetBlob(
    const ReadOptions& read_options, MemoryAllocator* allocator,
    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>&
        blob_reqs,
    uint64_t* bytes_read) const {
  const size_t num_blobs = blob_reqs.size();
  assert(num_blobs > 0);
  assert(num_blobs <= MultiGetContext::MAX_BATCH_SIZE);

#ifndef NDEBUG
  for (size_t i = 0; i < num_blobs - 1; ++i) {
    assert(blob_reqs[i].first->offset <= blob_reqs[i + 1].first->offset);
  }
#endif  // !NDEBUG

  std::vector<FSReadRequest> read_reqs;
  autovector<uint64_t> adjustments;
  uint64_t total_len = 0;
  read_reqs.reserve(num_blobs);
  for (size_t i = 0; i < num_blobs; ++i) {
    BlobReadRequest* const req = blob_reqs[i].first;
    assert(req);
    assert(req->user_key);
    assert(req->status);

    const size_t key_size = req->user_key->size();
    const uint64_t offset = req->offset;
    const uint64_t value_size = req->len;

    if (!IsValidBlobOffset(offset, key_size, value_size, file_size_,
                           has_footer_)) {
      *req->status = Status::Corruption(
          "Invalid blob offset " + std::to_string(offset) + " for value size " +
          std::to_string(value_size) + " in " + file_reader_->file_name() +
          " (file size " + std::to_string(file_size_) + ")");
      continue;
    }
    if (req->compression != compression_type_) {
      *req->status =
          Status::Corruption("Compression type mismatch when reading a blob");
      continue;
    }

    const uint64_t adjustment =
        read_options.verify_checksums
            ? BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size)
            : 0;
    assert(req->offset >= adjustment);
    adjustments.push_back(adjustment);

    FSReadRequest read_req;
    read_req.offset = req->offset - adjustment;
    read_req.len = req->len + adjustment;
    total_len += read_req.len;
    read_reqs.emplace_back(std::move(read_req));
  }

  RecordTick(statistics_, BLOB_DB_BLOB_FILE_BYTES_READ, total_len);

  if (read_reqs.empty()) {
    if (bytes_read) {
      *bytes_read = 0;
    }
    return;
  }

  Buffer buf;
  AlignedBuffer direct_io_buffer;

  Status s;
  bool direct_io = file_reader_->use_direct_io();
  if (direct_io) {
    for (size_t i = 0; i < read_reqs.size(); ++i) {
      read_reqs[i].scratch = nullptr;
    }
  } else {
    buf.reset(new char[total_len]);
    std::ptrdiff_t pos = 0;
    for (size_t i = 0; i < read_reqs.size(); ++i) {
      read_reqs[i].scratch = buf.get() + pos;
      pos += read_reqs[i].len;
    }
  }
  TEST_SYNC_POINT("BlobFileReader::MultiGetBlob:ReadFromFile");
  PERF_COUNTER_ADD(blob_read_count, num_blobs);
  PERF_COUNTER_ADD(blob_read_byte, total_len);
  IOOptions opts;
  IODebugContext dbg;
  s = file_reader_->PrepareIOOptions(read_options, opts, &dbg);
  if (s.ok()) {
    AlignedBufferAllocationContext direct_io_context{&direct_io_buffer};
    TEST_SYNC_POINT_CALLBACK("BlobFileReader::MultiGetBlob:Requests",
                             &read_reqs);
    s = file_reader_->MultiRead(opts, read_reqs.data(), read_reqs.size(),
                                &direct_io_context, &dbg);
  }
  if (!s.ok()) {
    for (auto& req : read_reqs) {
      req.status.PermitUncheckedError();
    }
    for (auto& blob_req : blob_reqs) {
      BlobReadRequest* const req = blob_req.first;
      assert(req);
      assert(req->status);

      if (!req->status->IsCorruption()) {
        // Avoid overwriting corruption status.
        *req->status = s;
      }
    }
    return;
  }

  assert(s.ok());

  uint64_t total_bytes = 0;
  for (size_t i = 0, j = 0; i < num_blobs; ++i) {
    BlobReadRequest* const req = blob_reqs[i].first;
    assert(req);
    assert(req->user_key);
    assert(req->status);

    if (!req->status->ok()) {
      continue;
    }

    assert(j < read_reqs.size());
    auto& read_req = read_reqs[j++];
    const auto& record_slice = read_req.result;
    if (read_req.status.ok() && record_slice.size() != read_req.len) {
      read_req.status = IOStatus::Corruption(
          "Incomplete blob read from " + file_reader_->file_name() +
          " at offset " + std::to_string(read_req.offset) + ": expected " +
          std::to_string(read_req.len) + " bytes, got " +
          std::to_string(record_slice.size()));
    }

    *req->status = read_req.status;
    if (!req->status->ok()) {
      continue;
    }

    // Verify checksums if enabled
    if (read_options.verify_checksums) {
      *req->status = VerifyBlob(record_slice, *req->user_key, req->len);
      if (!req->status->ok()) {
        continue;
      }
    }

    // Uncompress blob if needed
    Slice value_slice(record_slice.data() + adjustments[j - 1], req->len);
    *req->status = UncompressBlobContentsIfNeeded(
        value_slice, compression_type_, decompressor_.get(), allocator, clock_,
        statistics_, &blob_reqs[i].second);
    if (req->status->ok()) {
      total_bytes += record_slice.size();
    }
  }

  if (bytes_read) {
    *bytes_read = total_bytes;
  }
}

void BlobFileReader::MultiGetBlobRange(
    const ReadOptions& read_options,
    autovector<std::pair<BlobRangeReadRequest*, std::unique_ptr<BlobContents>>>&
        blob_reqs,
    uint64_t* bytes_read) const {
  const size_t num_blobs = blob_reqs.size();
  assert(num_blobs > 0);
  assert(num_blobs <= MultiGetContext::MAX_BATCH_SIZE);

  // Range reads are only issued for uncompressed blob references (a strict
  // sub-range of a compressed record cannot be decompressed in isolation).
  // Version::MultiGetBlobLazy rejects a compressed blob index before it reaches
  // here, so every request's blob index is uncompressed by contract; a
  // compressed blob file therefore means the blob index disagrees with the
  // file. Report that as the compression-type mismatch it is -- exactly like
  // the whole-value MultiGetBlob path -- rather than as a usage error. (Unlike
  // the single-read path, BlobSource has no per-request compression to check
  // for a range read, so this reader-level check is the range multi path's
  // compression backstop.)
  if (compression_type_ != kNoCompression) {
    for (auto& blob_req : blob_reqs) {
      assert(blob_req.first);
      assert(blob_req.first->status);
      *blob_req.first->status =
          Status::Corruption("Compression type mismatch when reading a blob");
    }
    return;
  }

#ifndef NDEBUG
  for (size_t i = 0; i < num_blobs - 1; ++i) {
    assert(blob_reqs[i].first->offset + blob_reqs[i].first->range_offset <=
           blob_reqs[i + 1].first->offset +
               blob_reqs[i + 1].first->range_offset);
  }
#endif  // !NDEBUG

  std::vector<FSReadRequest> read_reqs;
  uint64_t total_len = 0;
  read_reqs.reserve(num_blobs);
  for (size_t i = 0; i < num_blobs; ++i) {
    BlobRangeReadRequest* const req = blob_reqs[i].first;
    assert(req);
    assert(req->status);

    const size_t key_size = req->user_key.size();
    // Validate that the full value region is within the file (same check
    // GetBlob performs); this guards the sub-range read below.
    if (!IsValidBlobOffset(req->offset, key_size, req->value_size, file_size_,
                           has_footer_)) {
      *req->status = Status::Corruption(
          "Invalid blob offset " + std::to_string(req->offset) +
          " for value size " + std::to_string(req->value_size) + " in " +
          file_reader_->file_name() + " (file size " +
          std::to_string(file_size_) + ")");
      continue;
    }
    // The requested sub-range must lie within the value.
    if (req->range_offset > req->value_size ||
        req->range_length > req->value_size - req->range_offset) {
      *req->status = Status::InvalidArgument(
          "Blob range [" + std::to_string(req->range_offset) + ", +" +
          std::to_string(req->range_length) +
          ") out of bounds for value size " + std::to_string(req->value_size) +
          " in " + file_reader_->file_name());
      continue;
    }

    // Read only the requested bytes, at the value's file position plus the
    // range offset -- no record-header adjustment, no whole-record checksum.
    FSReadRequest read_req;
    read_req.offset = req->offset + req->range_offset;
    read_req.len = req->range_length;
    total_len += read_req.len;
    read_reqs.emplace_back(std::move(read_req));
  }

  RecordTick(statistics_, BLOB_DB_BLOB_FILE_BYTES_READ, total_len);

  if (read_reqs.empty()) {
    if (bytes_read) {
      *bytes_read = 0;
    }
    return;
  }

  Buffer buf;
  AlignedBuffer direct_io_buffer;

  Status s;
  bool direct_io = file_reader_->use_direct_io();
  if (direct_io) {
    for (size_t i = 0; i < read_reqs.size(); ++i) {
      read_reqs[i].scratch = nullptr;
    }
  } else {
    buf.reset(new char[total_len]);
    std::ptrdiff_t pos = 0;
    for (size_t i = 0; i < read_reqs.size(); ++i) {
      read_reqs[i].scratch = buf.get() + pos;
      pos += read_reqs[i].len;
    }
  }
  TEST_SYNC_POINT("BlobFileReader::MultiGetBlobRange:ReadFromFile");
  PERF_COUNTER_ADD(blob_read_count, num_blobs);
  PERF_COUNTER_ADD(blob_read_byte, total_len);
  IOOptions opts;
  IODebugContext dbg;
  s = file_reader_->PrepareIOOptions(read_options, opts, &dbg);
  if (s.ok()) {
    AlignedBufferAllocationContext direct_io_context{&direct_io_buffer};
    TEST_SYNC_POINT_CALLBACK("BlobFileReader::MultiGetBlobRange:Requests",
                             &read_reqs);
    s = file_reader_->MultiRead(opts, read_reqs.data(), read_reqs.size(),
                                &direct_io_context, &dbg);
  }
  if (!s.ok()) {
    // Batch read failed; s is written to every request's status below, so these
    // per-request FS statuses carry nothing extra.
    for (auto& req : read_reqs) {
      req.status.PermitUncheckedError();
    }
    for (auto& blob_req : blob_reqs) {
      BlobRangeReadRequest* const req = blob_req.first;
      assert(req);
      assert(req->status);
      if (!req->status->IsCorruption() && !req->status->IsInvalidArgument()) {
        // Avoid overwriting per-request validation errors.
        *req->status = s;
      }
    }
    return;
  }

  assert(s.ok());

  TEST_SYNC_POINT_CALLBACK("BlobFileReader::MultiGetBlobRange:TamperWithResult",
                           &read_reqs);

  uint64_t total_bytes = 0;
  for (size_t i = 0, j = 0; i < num_blobs; ++i) {
    BlobRangeReadRequest* const req = blob_reqs[i].first;
    assert(req);
    assert(req->status);

    if (!req->status->ok()) {
      continue;
    }

    assert(j < read_reqs.size());
    auto& read_req = read_reqs[j++];
    const Slice& range_slice = read_req.result;
    if (read_req.status.ok() && range_slice.size() != read_req.len) {
      read_req.status = IOStatus::Corruption(
          "Incomplete blob range read from " + file_reader_->file_name() +
          " at offset " + std::to_string(read_req.offset) + ": expected " +
          std::to_string(read_req.len) + " bytes, got " +
          std::to_string(range_slice.size()));
    }

    *req->status = read_req.status;
    if (!req->status->ok()) {
      continue;
    }

    // The blob is uncompressed, so the bytes read are exactly the requested
    // value bytes; copy them into an owned BlobContents (no decompression).
    BlobContentsCreator::Create(&blob_reqs[i].second, /*out_charge=*/nullptr,
                                range_slice, kNoCompression,
                                /*allocator=*/nullptr);
    total_bytes += range_slice.size();
  }

  if (bytes_read) {
    *bytes_read = total_bytes;
  }
}

Status BlobFileReader::VerifyBlob(const Slice& record_slice,
                                  const Slice& user_key, uint64_t value_size) {
  PERF_TIMER_GUARD(blob_checksum_time);

  BlobLogRecord record;

  const Slice header_slice(record_slice.data(), BlobLogRecord::kHeaderSize);

  {
    const Status s = record.DecodeHeaderFrom(header_slice);
    if (!s.ok()) {
      return s;
    }
  }

  if (record.key_size != user_key.size()) {
    return Status::Corruption("Key size mismatch when reading blob");
  }

  if (record.value_size != value_size) {
    return Status::Corruption("Value size mismatch when reading blob");
  }

  record.key =
      Slice(record_slice.data() + BlobLogRecord::kHeaderSize, record.key_size);
  if (record.key != user_key) {
    return Status::Corruption("Key mismatch when reading blob");
  }

  record.value = Slice(record.key.data() + record.key_size, value_size);

  {
    TEST_SYNC_POINT_CALLBACK("BlobFileReader::VerifyBlob:CheckBlobCRC",
                             &record);

    const Status s = record.CheckBlobCRC();
    if (!s.ok()) {
      return s;
    }
  }

  return Status::OK();
}

BlobRelocationFileReader::BlobRelocationFileReader(uint32_t column_family_id,
                                                   uint64_t file_size)
    : column_family_id_(column_family_id),
      file_size_(file_size),
      internal_comparator_(BytewiseComparator()) {}

struct BlobRelocationFileReader::PinnedLocationBlocks {
  BlockBasedTable::PinnedDataBlocks blocks;
};

BlobRelocationFileReader::~BlobRelocationFileReader() = default;

size_t BlobRelocationFileReader::pinned_location_block_bytes() const {
  return pinned_location_blocks_ != nullptr
             ? pinned_location_blocks_->blocks.memory_bytes
             : 0;
}

BlockBasedTable* BlobRelocationFileReader::table() const {
  return static_cast_with_check<BlockBasedTable>(table_reader_.get());
}

Status BlobRelocationFileReader::Open(
    const ImmutableOptions& immutable_options, const ReadOptions& read_options,
    const FileOptions& file_options, HistogramImpl* blob_file_read_hist,
    uint32_t column_family_id, const BlobPhysicalFile& file,
    const std::string& db_session_id,
    std::shared_ptr<const TableFactory> factory,
    CompressionManager* compression_manager,
    uint8_t block_protection_bytes_per_key, bool pin_location_blocks,
    const std::shared_ptr<IOTracer>& io_tracer,
    BlockCacheTracer* block_cache_tracer,
    std::unique_ptr<BlobRelocationFileReader>* reader) {
  assert(reader != nullptr);
  if (!file.is_relocation || file.open_info.file_number == 0 ||
      file.file_size == 0 || db_session_id.empty() || file.tail_size == 0 ||
      file.tail_size > file.file_size) {
    return Status::InvalidArgument("Invalid blob relocation file metadata");
  }

  uint64_t file_size = 0;
  std::unique_ptr<RandomAccessFileReader> file_reader;
  Status status = BlobFileReader::OpenFile(
      immutable_options, file_options, blob_file_read_hist,
      file.open_info.file_number, io_tracer, &file_size, &file_reader,
      /*skip_footer_size_check=*/false, /*is_relocation_file=*/true);
  if (!status.ok()) {
    return status;
  }
  if (file_size != file.file_size) {
    return Status::Corruption("Blob relocation file size mismatch");
  }
  // No separate prefix read: `file.is_relocation` already says this is a
  // relocation file, and the table footer, file number, tail size and directory
  // digest checked below identify it.

  std::unique_ptr<BlobRelocationFileReader> relocation(
      new BlobRelocationFileReader(column_family_id, file_size));
  assert(factory != nullptr);
  relocation->file_options_ = file_options;
  const std::shared_ptr<const SliceTransform> no_prefix_extractor;
  TableReaderOptions table_reader_options(
      immutable_options, no_prefix_extractor, compression_manager,
      relocation->file_options_, relocation->internal_comparator_,
      block_protection_bytes_per_key,
      /*skip_filters=*/true, /*immortal=*/false,
      /*force_direct_prefetch=*/false, /*level=*/-1, block_cache_tracer);
  table_reader_options.cur_file_num = file.open_info.file_number;
  table_reader_options.cur_db_session_id = db_session_id;
  table_reader_options.tail_size = file.tail_size;
  status = factory->NewTableReader(read_options, table_reader_options,
                                   std::move(file_reader), file_size,
                                   &relocation->table_reader_,
                                   /*prefetch_index_and_filter_in_cache=*/true);
  if (!status.ok()) {
    return status;
  }
  // The record checksum is the only check of a relocated value, so it must be
  // CRC32C (see "Record" in db/blob/blob_relocation_file.h).
  if (relocation->table()->get_rep()->footer.checksum_type() != kCRC32c) {
    return Status::Corruption(
        "Blob relocation file checksum type is not CRC32C");
  }

  const std::shared_ptr<const TableProperties> properties =
      relocation->table_reader_->GetTableProperties();
  if (properties == nullptr) {
    return Status::Corruption("Blob relocation file has no table properties");
  }
  relocation->tail_size_ =
      FileMetaData::CalculateTailSize(file_size, *properties);
  if (relocation->tail_size_ != file.tail_size) {
    return Status::Corruption("Blob relocation metadata tail size mismatch");
  }
  if (properties->column_family_id != column_family_id) {
    return Status::Corruption("Blob relocation column family mismatch");
  }
  if (properties->orig_file_number != file.open_info.file_number ||
      properties->db_session_id.empty()) {
    return Status::Corruption("Blob relocation file identity is missing");
  }
  const UserCollectedProperties::const_iterator directory_it =
      properties->user_collected_properties.find(
          kBlobRelocationDirectoryPropertyName);
  const UserCollectedProperties::const_iterator stats_it =
      properties->user_collected_properties.find(
          kEmbeddedBlobSstStatsPropertyName);
  if (directory_it == properties->user_collected_properties.end() ||
      stats_it == properties->user_collected_properties.end()) {
    return Status::Corruption("Blob relocation file metadata is missing");
  }
  // The directory is checked here, then only its totals and digest are kept:
  // a lookup proves a value exists by its key match (CheckEntry).
  Slice encoded_directory = directory_it->second;
  TEST_SYNC_POINT_CALLBACK("BlobRelocationFileReader::Open:EncodedDirectory",
                           &encoded_directory);
  BlobRelocationDirectory directory;
  status = BlobRelocationDirectory::DecodeFrom(encoded_directory, &directory);
  if (!status.ok()) {
    return status;
  }
  status = directory.ValidateForFileSize(file_size);
  if (!status.ok()) {
    return status;
  }
  // Check that every origin and served file is older than the file itself,
  // that the directory (a table property) fits in the tail, and that the
  // records fit between the prefix and the tail.
  if (directory.origins().back().origin_file_number >=
          file.open_info.file_number ||
      directory.served_file_numbers().back() >= file.open_info.file_number) {
    return Status::Corruption(
        "Blob relocation directory names a file that is not older");
  }
  if (directory.encoded_size() > file.tail_size ||
      file_size - file.tail_size < kBlobRelocationFilePrefixSize ||
      directory.total_record_bytes() >
          file_size - file.tail_size - kBlobRelocationFilePrefixSize) {
    return Status::Corruption("Blob relocation directory exceeds its region");
  }
  relocation->total_entries_ = directory.total_entries();
  relocation->total_record_bytes_ = directory.total_record_bytes();
  relocation->directory_digest_ = directory.directory_digest();
  if (relocation->directory_digest_ != file.directory_digest) {
    return Status::Corruption("Blob relocation directory digest mismatch");
  }
  EmbeddedBlobStats stats;
  status = DecodeEmbeddedBlobStats(stats_it->second, &stats);
  if (!status.ok()) {
    return status;
  }
  const uint64_t entry_count = relocation->total_entries_;
  const bool trailer_bytes_overflow =
      entry_count >
      std::numeric_limits<uint64_t>::max() / kSimpleGen2BlobTrailerSize;
  const uint64_t trailer_bytes =
      trailer_bytes_overflow ? 0 : entry_count * kSimpleGen2BlobTrailerSize;
  // One location entry per group of up to kBlobRelocationGroupSize values of
  // one origin (see "Location entry" in db/blob/blob_relocation_file.h). The
  // directory entry counts give the exact number of groups. The group counts
  // inside the entries are checked when a lookup decodes an entry; checking
  // their sum here would read every location block at open.
  uint64_t group_count = 0;
  for (const BlobRelocationOrigin& origin : directory.origins()) {
    group_count += (origin.entry_count + kBlobRelocationGroupSize - 1) /
                   kBlobRelocationGroupSize;
  }
  if (!stats.HasRecords() || stats.blob_count != entry_count ||
      properties->num_entries != group_count || trailer_bytes_overflow ||
      stats.payload_bytes >
          std::numeric_limits<uint64_t>::max() - trailer_bytes ||
      stats.payload_bytes + trailer_bytes != relocation->total_record_bytes_) {
    return Status::Corruption("Blob relocation file entry totals mismatch");
  }

  // The encoded directory in the table properties is not needed after open.
  relocation->table()->DropUserCollectedProperty(
      kBlobRelocationDirectoryPropertyName);

  if (pin_location_blocks) {
    TEST_SYNC_POINT("BlobRelocationFileReader::Open:PinLocationBlocks");
    std::unique_ptr<PinnedLocationBlocks> pinned =
        std::make_unique<PinnedLocationBlocks>();
    const Status pin_status =
        relocation->table()->PinDataBlocks(read_options, &pinned->blocks);
    if (pin_status.ok()) {
      relocation->pinned_location_blocks_ = std::move(pinned);
    } else {
      // Not an open failure: normal lookups read the same blocks.
      ROCKS_LOG_WARN(immutable_options.logger,
                     "Cannot keep the location blocks of blob relocation file "
                     "#%" PRIu64 " in memory; using normal lookups: %s",
                     file.open_info.file_number, pin_status.ToString().c_str());
      // The read that opened this file still returns the right result, so
      // db_stress read fault injection must not expect it to fail.
      IGNORE_STATUS_IF_ERROR(pin_status);
    }
  }

  *reader = std::move(relocation);
  return Status::OK();
}

Status BlobRelocationFileReader::PrepareLookup(
    const BlobIndex& stable_blob_index, uint64_t range_offset,
    size_t range_length) const {
  return ValidateRelocationBlobReadRequest(stable_blob_index, range_offset,
                                           range_length);
}

void BlobRelocationFileReader::EncodeLookupKey(
    const BlobIndex& stable_blob_index, char* lookup_key) {
  EncodeBlobRelocationKeyTo(stable_blob_index.origin_file_number(),
                            stable_blob_index.original_value_offset(),
                            lookup_key);
  EncodeFixed64(lookup_key + kBlobRelocationKeySize,
                PackSequenceAndType(kMaxSequenceNumber, kValueTypeForSeek));
}

Status BlobRelocationFileReader::CheckEntry(const BlobIndex& stable_blob_index,
                                            const Slice& internal_key,
                                            const Slice& value,
                                            BlobIndex* same_file_blob_index,
                                            DecodedGroupCache* cache) {
  assert(same_file_blob_index != nullptr);
  // The lookup found the first location entry at or after the lookup key. It
  // holds the value only if it has the same origin. Its key holds the origin
  // and the original offset of the group's last value, so with the same origin
  // that offset is at or after the requested offset.
  const BlobRelocationGroup* group = nullptr;
  BlobRelocationGroup decoded;
  if (cache != nullptr && cache->valid && internal_key == cache->internal_key) {
    group = &cache->group;
  } else {
    ParsedInternalKey parsed_key;
    Status status = ParseInternalKey(internal_key, &parsed_key,
                                     /*log_err_key=*/false);
    if (!status.ok()) {
      return status;
    }
    uint64_t origin_file_number = 0;
    uint64_t last_original_value_offset = 0;
    status = DecodeBlobRelocationKey(parsed_key.user_key, &origin_file_number,
                                     &last_original_value_offset);
    if (!status.ok() || parsed_key.sequence != 0 ||
        parsed_key.type != kTypeValue) {
      return Status::Corruption("Invalid blob relocation entry key");
    }
    if (origin_file_number != stable_blob_index.origin_file_number()) {
      return Status::Corruption("Blob relocation entry is missing");
    }
    TEST_SYNC_POINT("BlobRelocationFileReader::CheckEntry:Decode");
    if (cache != nullptr) {
      cache->valid = false;
    }
    BlobRelocationGroup* const target =
        cache != nullptr ? &cache->group : &decoded;
    status =
        DecodeBlobRelocationGroup(value, last_original_value_offset, target);
    if (!status.ok()) {
      return status;
    }
    if (cache != nullptr) {
      cache->internal_key.assign(internal_key.data(), internal_key.size());
      cache->origin_file_number = origin_file_number;
      cache->valid = true;
    }
    group = target;
  }
  const BlobRelocationGroup::Value* const found =
      group->Find(stable_blob_index.original_value_offset());
  if (found == nullptr) {
    return Status::Corruption("Blob relocation entry is missing");
  }
  // A same-file BlobIndex on the stack: type, file number, record offset,
  // stored size and compression. The location entry has no compression type:
  // the record's compression marker must match the one of
  // `stable_blob_index`, and the record read checks that.
  char encoded[2 + 2 * kMaxVarint64Length + 1];
  char* end = encoded;
  *end++ = static_cast<char>(BlobIndex::Type::kBlob);
  end = EncodeVarint64(end, kCurrentFileBlobIndexFileNumber);
  end = EncodeVarint64(end, found->record_offset);
  end = EncodeVarint64(end, found->stored_value_size);
  *end++ = static_cast<char>(stable_blob_index.compression());
  Status status = same_file_blob_index->DecodeFrom(
      Slice(encoded, static_cast<size_t>(end - encoded)));
  if (!status.ok()) {
    return status;
  }
  if (same_file_blob_index->size() != stable_blob_index.size()) {
    return Status::Corruption("Blob relocation entry metadata mismatch");
  }
  return Status::OK();
}

void BlobRelocationFileReader::MultiGetBlob(const ReadOptions& read_options,
                                            MemoryAllocator* allocator,
                                            size_t num_reads,
                                            RelocationBlobReadRequest* requests,
                                            uint64_t* bytes_read) const {
  if (bytes_read != nullptr) {
    *bytes_read = 0;
  }
  if (num_reads == 0) {
    return;
  }
  assert(requests != nullptr);

  // Checks each request once, then looks up the valid ones in key order. The
  // lookup keys and the same-file requests of one batch
  // (MultiGetContext::MAX_BATCH_SIZE) live on the stack. The lookup order is on
  // the stack while the call has at most one batch of requests. The record
  // reads and the cached key of the decoded group can still allocate on the
  // heap.
  constexpr size_t kBatch = MultiGetContext::MAX_BATCH_SIZE;
  autovector<size_t, kBatch> lookup_order;
  for (size_t i = 0; i < num_reads; ++i) {
    RelocationBlobReadRequest& request = requests[i];
    assert(request.blob_index != nullptr);
    assert(request.output != nullptr);
    assert(request.status != nullptr);
    request.output->allocator = allocator;
    request.output->contents.reset();
    request.output->checksum_context.reset();
    *request.status = PrepareLookup(*request.blob_index, request.range_offset,
                                    request.range_length);
    if (request.status->ok()) {
      // The record checksum is bound to the value's stable identity (see
      // "Record" in db/blob/blob_relocation_file.h).
      request.output->checksum_context = SimpleGen2ChecksumContext{
          BlobRelocationChecksumSeed(request.blob_index->origin_file_number()),
          request.blob_index->original_value_offset()};
      lookup_order.push_back(i);
    }
  }
  std::sort(lookup_order.begin(), lookup_order.end(),
            [requests](size_t lhs, size_t rhs) {
              const BlobIndex& left = *requests[lhs].blob_index;
              const BlobIndex& right = *requests[rhs].blob_index;
              return std::make_tuple(left.origin_file_number(),
                                     left.original_value_offset()) <
                     std::make_tuple(right.origin_file_number(),
                                     right.original_value_offset());
            });

  uint64_t total_bytes_read = 0;
  constexpr size_t kLookupKeySize = kBlobRelocationKeySize + kNumInternalBytes;
  for (size_t begin = 0; begin < lookup_order.size(); begin += kBatch) {
    const size_t count = std::min(lookup_order.size() - begin, kBatch);
    // One raw lookup of the batch's keys. Pinned or cached data blocks need no
    // read. MultiGetRawEntries() reads the missing blocks, with one batched
    // read when two or more are missing.
    std::array<char, kBatch * kLookupKeySize> lookup_key_bytes;
    std::array<Slice, kBatch> lookup_keys;
    for (size_t k = 0; k < count; ++k) {
      char* const lookup_key = lookup_key_bytes.data() + k * kLookupKeySize;
      EncodeLookupKey(*requests[lookup_order[begin + k]].blob_index,
                      lookup_key);
      lookup_keys[k] = Slice(lookup_key, kLookupKeySize);
    }
    autovector<BlobIndex, kBatch> same_file_blob_indexes;
    same_file_blob_indexes.resize(count);
    // Keys are sorted, so the keys that fall in one location entry come one
    // after another: the entry is decoded once for all of them.
    DecodedGroupCache group_cache;
    const auto on_entry = [&](size_t k, const Status& lookup_status,
                              const Slice& internal_key, const Slice& value) {
      RelocationBlobReadRequest& request = requests[lookup_order[begin + k]];
      if (lookup_status.IsNotFound()) {
        *request.status =
            Status::Corruption("Blob relocation entry is missing");
      } else if (!lookup_status.ok()) {
        *request.status = lookup_status;
      } else {
        *request.status = CheckEntry(*request.blob_index, internal_key, value,
                                     &same_file_blob_indexes[k], &group_cache);
      }
    };
    if (pinned_location_blocks_ != nullptr) {
      table()->MultiGetRawEntriesPinned(pinned_location_blocks_->blocks, count,
                                        lookup_keys.data(), on_entry);
    } else {
      table()->MultiGetRawEntries(read_options, count, lookup_keys.data(),
                                  on_entry);
    }

    // The table pins nothing into these; each value goes to
    // request.output->contents.
    autovector<PinnableSlice, kBatch> unused_results;
    autovector<SameFileBlobReadRequest, kBatch> same_file_requests;
    for (size_t k = 0; k < count; ++k) {
      RelocationBlobReadRequest& request = requests[lookup_order[begin + k]];
      if (!request.status->ok()) {
        continue;
      }
      // Same rule as for normal blob files: check the record checksum only when
      // verify_checksums is set and the check needs no extra read (see the
      // read table in db/blob/blob_relocation_file.h).
      const BlobVerifyPolicy verify_policy =
          BlobVerifyPolicy::kVerifyIfNoAmplification;
      unused_results.emplace_back();
      SameFileBlobReadRequest same_file_request;
      same_file_request.blob_index = &same_file_blob_indexes[k];
      same_file_request.range_offset = request.range_offset;
      same_file_request.range_length = request.range_length;
      same_file_request.verify_policy = verify_policy;
      same_file_request.result = &unused_results.back();
      same_file_request.status = request.status;
      same_file_request.standalone = request.output;
      same_file_requests.push_back(same_file_request);
    }
    if (!same_file_requests.empty()) {
      // At most kBatch requests, so they are contiguous in the inline storage.
      table()->MultiGetSameFileBlob(read_options, same_file_requests.size(),
                                    &same_file_requests[0]);
    }

    // Add the record size estimate to `bytes_read`. It does not count the
    // index and data block reads.
    for (size_t k = 0; k < count; ++k) {
      const RelocationBlobReadRequest& request =
          requests[lookup_order[begin + k]];
      if (!request.status->ok()) {
        continue;
      }
      const BlobIndex& blob_index = *request.blob_index;
      total_bytes_read += request.range_length == kWholeBlobLength
                              ? blob_index.size() + kSimpleGen2BlobTrailerSize
                              : request.range_length;
    }
  }
  if (bytes_read != nullptr) {
    *bytes_read = total_bytes_read;
  }
}

std::unique_ptr<InternalIterator> BlobRelocationFileReader::NewLookupIterator(
    ReadOptions* lookup_options) const {
  assert(lookup_options != nullptr);
  lookup_options->iterate_lower_bound = nullptr;
  lookup_options->iterate_upper_bound = nullptr;
  lookup_options->async_io = false;
  lookup_options->readahead_size = 0;
  // Each relocation table entry is a location entry whose key has type
  // kTypeValue and sequence 0. The table has the embedded blob stats property,
  // but BlockBasedTable::NewIterator() does not wrap the iterator of the caller
  // kBlobRelocationFileRead. So FindBlobIndex() sees the raw entries, and
  // CheckEntry() rejects an entry with a wrong type instead of the wrapper
  // decoding it as a BlobIndex.
  return std::unique_ptr<InternalIterator>(table_reader_->NewIterator(
      *lookup_options, /*prefix_extractor=*/nullptr, /*arena=*/nullptr,
      /*skip_filters=*/true, TableReaderCaller::kBlobRelocationFileRead,
      /*compaction_readahead_size=*/0,
      /*allow_unprepared_value=*/false));
}

Status BlobRelocationFileReader::FindBlobIndex(
    InternalIterator* iterator, const BlobIndex& stable_blob_index,
    BlobIndex* same_file_blob_index, DecodedGroupCache* cache) const {
  assert(iterator != nullptr);
  assert(same_file_blob_index != nullptr);
  Status status =
      PrepareLookup(stable_blob_index, /*range_offset=*/0, kWholeBlobLength);
  if (!status.ok()) {
    return status;
  }
  if (cache != nullptr && cache->valid &&
      cache->origin_file_number == stable_blob_index.origin_file_number()) {
    const BlobRelocationGroup& group = cache->group;
    const uint64_t offset = stable_blob_index.original_value_offset();
    if (offset >= group.values[0].original_value_offset &&
        offset <= group.values[group.count - 1].original_value_offset) {
      return CheckEntry(stable_blob_index, Slice(cache->internal_key), Slice(),
                        same_file_blob_index, cache);
    }
  }
  // The internal lookup key, built on the stack: kBlobRelocationKeySize (16
  // bytes) + kNumInternalBytes (8 bytes).
  char lookup_key[kBlobRelocationKeySize + kNumInternalBytes];
  EncodeLookupKey(stable_blob_index, lookup_key);
  iterator->Seek(Slice(lookup_key, sizeof(lookup_key)));
  if (!iterator->Valid()) {
    status = iterator->status();
    return status.ok() ? Status::Corruption("Blob relocation entry is missing")
                       : status;
  }
  return CheckEntry(stable_blob_index, iterator->key(), iterator->value(),
                    same_file_blob_index, cache);
}

void BlobRelocationFileReader::MultiGetStoredBlobs(
    const ReadOptions& read_options, uint64_t coalesce_bytes,
    size_t num_requests, StoredRelocationFileReadRequest* requests,
    uint64_t max_stored_value_size, CoalescedReadBuffers* buffers,
    uint64_t* bytes_read) const {
  if (bytes_read != nullptr) {
    *bytes_read = 0;
  }
  if (num_requests == 0) {
    return;
  }
  if (requests == nullptr) {
    return;
  }

  using OrderedRequest = std::tuple<uint64_t, uint64_t, size_t>;
  std::vector<OrderedRequest> order;
  order.reserve(num_requests);
  for (size_t i = 0; i < num_requests; ++i) {
    StoredRelocationFileReadRequest& request = requests[i];
    if (request.status == nullptr) {
      continue;
    }
    Status& request_status = *request.status;
    request_status = Status::OK();
    request.record_checksum = 0;
    if (request.stored_payload != nullptr) {
      *request.stored_payload = Slice();
    }
    if (request.origin_file_number == 0) {
      request_status =
          Status::InvalidArgument("Stored relocation request has no origin");
      continue;
    }
    if (request.stored_value_size > max_stored_value_size) {
      request_status =
          Status::MemoryLimit("Oversized stored relocation request");
      continue;
    }
    order.emplace_back(request.origin_file_number,
                       request.original_value_offset, i);
  }
  std::sort(order.begin(), order.end());

  ReadOptions lookup_options(read_options);
  std::unique_ptr<InternalIterator> iterator =
      NewLookupIterator(&lookup_options);
  std::vector<BlobIndex> same_file_indexes(num_requests);
  // Requests are sorted, so the requests of one location entry come one after
  // another and share one seek and one decode.
  DecodedGroupCache group_cache;
  std::vector<StoredSameFileBlobReadRequest> same_file_requests;
  same_file_requests.reserve(order.size());
  // The index in `requests` of each entry of `same_file_requests`.
  std::vector<size_t> same_file_owners;
  same_file_owners.reserve(order.size());
  // The requests whose location entry was found, as indexes into `requests`.
  std::vector<size_t> found;
  found.reserve(order.size());
  for (const OrderedRequest& ordered_request : order) {
    const size_t index = std::get<2>(ordered_request);
    StoredRelocationFileReadRequest& request = requests[index];
    assert(request.status != nullptr);
    Status& request_status = *request.status;
    // BlobIndex has no setters, so build the stable index by encoding and
    // decoding it. DecodeFrom() checks the identity fields; FindBlobIndex()
    // runs the full Validate().
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, request.origin_file_number,
        {.origin_file_number = request.origin_file_number,
         .original_value_offset = request.original_value_offset,
         .stored_value_size = request.stored_value_size,
         .compression = request.compression});
    BlobIndex stable_index;
    request_status = stable_index.DecodeFrom(Slice(encoded));
    if (!request_status.ok()) {
      continue;
    }
    request_status = FindBlobIndex(iterator.get(), stable_index,
                                   &same_file_indexes[index], &group_cache);
    if (!request_status.ok()) {
      continue;
    }
    found.push_back(index);
  }
  TEST_SYNC_POINT_CALLBACK(
      "BlobRelocationFileReader::MultiGetStoredBlobs:FoundIndexes",
      &same_file_indexes);
  // The location entries give each value its record in this file (stored
  // bytes plus the kSimpleGen2BlobTrailerSize trailer). Two different values
  // whose records overlap mean that the location entries are corrupt, so the
  // later one gets Corruption here. Otherwise ReadCoalescedRanges() would
  // reject the overlap with InvalidArgument, which means a caller error. Two
  // requests for the same value are a caller error and keep that rule.
  // A batch that is already in file order skips the sort. A stable sort would
  // not change such a batch, so the result is the same either way.
  const auto by_offset = [&](size_t lhs, size_t rhs) {
    return same_file_indexes[lhs].offset() < same_file_indexes[rhs].offset();
  };
  if (!std::is_sorted(found.begin(), found.end(), by_offset)) {
    std::stable_sort(found.begin(), found.end(), by_offset);
  }
  uint64_t previous_end = 0;
  size_t previous = num_requests;
  for (size_t index : found) {
    const BlobIndex& physical = same_file_indexes[index];
    StoredRelocationFileReadRequest& request = requests[index];
    if (previous != num_requests && physical.offset() < previous_end &&
        (requests[previous].origin_file_number != request.origin_file_number ||
         requests[previous].original_value_offset !=
             request.original_value_offset)) {
      *request.status =
          Status::Corruption("Blob relocation location entries overlap");
      continue;
    }
    const uint64_t room =
        std::numeric_limits<uint64_t>::max() - physical.offset();
    const uint64_t end =
        room < kSimpleGen2BlobTrailerSize ||
                room - kSimpleGen2BlobTrailerSize < physical.size()
            ? std::numeric_limits<uint64_t>::max()
            : physical.offset() + physical.size() + kSimpleGen2BlobTrailerSize;
    previous_end = std::max(previous_end, end);
    previous = index;
    same_file_requests.push_back(StoredSameFileBlobReadRequest{
        physical, request.stored_payload, *request.status,
        SimpleGen2ChecksumContext{
            BlobRelocationChecksumSeed(request.origin_file_number),
            request.original_value_offset}});
    same_file_owners.push_back(index);
  }
  if (!same_file_requests.empty()) {
    table()->MultiGetStoredSameFileBlob(
        read_options, coalesce_bytes, same_file_requests.size(),
        same_file_requests.data(), max_stored_value_size, buffers, bytes_read);
    for (size_t k = 0; k < same_file_requests.size(); ++k) {
      requests[same_file_owners[k]].record_checksum =
          same_file_requests[k].record_checksum;
    }
  }
}

Status BlobRelocationFileReader::StreamStoredBlob(
    const ReadOptions& read_options, const BlobIndex& blob_index,
    const BlobChunkConsumer& consumer, uint32_t* record_checksum) const {
  Status status = blob_index.Validate();
  if (!status.ok()) {
    return status;
  }
  if (!blob_index.IsIndirect()) {
    return Status::NotSupported(
        "Stored streaming requires a stable blob index");
  }
  ReadOptions lookup_options(read_options);
  std::unique_ptr<InternalIterator> iterator =
      NewLookupIterator(&lookup_options);
  BlobIndex physical_index;
  status = FindBlobIndex(iterator.get(), blob_index, &physical_index,
                         /*cache=*/nullptr);
  return status.ok() ? table()->StreamStoredSameFileBlob(
                           read_options, physical_index,
                           SimpleGen2ChecksumContext{
                               BlobRelocationChecksumSeed(
                                   blob_index.origin_file_number()),
                               blob_index.original_value_offset()},
                           consumer, record_checksum)
                     : status;
}

}  // namespace ROCKSDB_NAMESPACE
