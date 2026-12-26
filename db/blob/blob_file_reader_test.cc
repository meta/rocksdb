//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blob_file_reader.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <functional>
#include <future>
#include <limits>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "db/blob/blob_contents.h"
#include "db/blob/blob_file_cache.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/blob/blob_log_writer.h"
#include "db/blob/blob_relocation_file.h"
#include "db/blob/blob_relocation_gc.h"
#include "db/blob/blob_source.h"
#include "db/blob/same_file_blob_reader.h"
#include "db/dbformat.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "env/composite_env_wrapper.h"
#include "env/emulated_clock.h"
#include "env/mock_env.h"
#include "file/file_prefetch_buffer.h"
#include "file/filename.h"
#include "file/random_access_file_reader.h"
#include "file/read_write_util.h"
#include "file/writable_file_writer.h"
#include "options/cf_options.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#include "rocksdb/options.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/perf_level.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/table.h"
#include "rocksdb/trace_reader_writer.h"
#include "table/block_based/block_based_table_builder.h"
#include "table/block_based/block_based_table_factory.h"
#include "table/embedded_blob_sst.h"
#include "table/format.h"
#include "table/meta_blocks.h"
#include "table/table_builder.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "trace_replay/block_cache_tracer.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/compression.h"
#include "util/crc32c.h"
#include "util/defer.h"
#include "util/mutexlock.h"
#include "util/random.h"
#include "utilities/fault_injection_env.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {

namespace {

// Creates a test blob file with `num` blobs in it.
void WriteBlobFile(const ImmutableOptions& immutable_options,
                   uint32_t column_family_id, bool has_ttl,
                   const ExpirationRange& expiration_range_header,
                   const ExpirationRange& expiration_range_footer,
                   uint64_t blob_file_number, const std::vector<Slice>& keys,
                   const std::vector<Slice>& blobs, CompressionType compression,
                   std::vector<uint64_t>& blob_offsets,
                   std::vector<uint64_t>& blob_sizes) {
  assert(!immutable_options.cf_paths.empty());
  size_t num = keys.size();
  assert(num == blobs.size());
  assert(num == blob_offsets.size());
  assert(num == blob_sizes.size());

  const std::string blob_file_path =
      BlobFileName(immutable_options.cf_paths.front().path, blob_file_number);
  std::unique_ptr<FSWritableFile> file;
  ASSERT_OK(NewWritableFile(immutable_options.fs.get(), blob_file_path, &file,
                            FileOptions()));

  std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
      std::move(file), blob_file_path, FileOptions(), immutable_options.clock));

  constexpr Statistics* statistics = nullptr;
  constexpr bool use_fsync = false;
  constexpr bool do_flush = false;

  BlobLogWriter blob_log_writer(std::move(file_writer), immutable_options.clock,
                                statistics, blob_file_number, use_fsync,
                                do_flush);

  BlobLogHeader header(column_family_id, compression, has_ttl,
                       expiration_range_header);

  ASSERT_OK(blob_log_writer.WriteHeader(WriteOptions(), header));

  std::vector<GrowableBuffer> compressed_blobs(num);
  std::vector<Slice> blobs_to_write(num);
  if (kNoCompression == compression) {
    for (size_t i = 0; i < num; ++i) {
      blobs_to_write[i] = blobs[i];
      blob_sizes[i] = blobs[i].size();
    }
  } else {
    auto compressor =
        GetBuiltinV2CompressionManager()->GetCompressor({}, compression);

    for (size_t i = 0; i < num; ++i) {
      ASSERT_OK(LegacyForceBuiltinCompression(*compressor,
                                              /*working_area=*/nullptr,
                                              blobs[i], &compressed_blobs[i]));
      blobs_to_write[i] = compressed_blobs[i].AsSlice();
      blob_sizes[i] = compressed_blobs[i].size();
    }
  }

  for (size_t i = 0; i < num; ++i) {
    uint64_t key_offset = 0;
    ASSERT_OK(blob_log_writer.AddRecord(WriteOptions(), keys[i],
                                        blobs_to_write[i], &key_offset,
                                        &blob_offsets[i]));
  }

  BlobLogFooter footer;
  footer.blob_count = num;
  footer.expiration_range = expiration_range_footer;

  std::string checksum_method;
  std::string checksum_value;
  ASSERT_OK(blob_log_writer.AppendFooter(WriteOptions(), footer,
                                         &checksum_method, &checksum_value));
}

// Creates a test blob file with a single blob in it. Note: this method
// makes it possible to test various corner cases by allowing the caller
// to specify the contents of various blob file header/footer fields.
void WriteBlobFile(const ImmutableOptions& immutable_options,
                   uint32_t column_family_id, bool has_ttl,
                   const ExpirationRange& expiration_range_header,
                   const ExpirationRange& expiration_range_footer,
                   uint64_t blob_file_number, const Slice& key,
                   const Slice& blob, CompressionType compression,
                   uint64_t* blob_offset, uint64_t* blob_size) {
  std::vector<Slice> keys{key};
  std::vector<Slice> blobs{blob};
  std::vector<uint64_t> blob_offsets{0};
  std::vector<uint64_t> blob_sizes{0};
  WriteBlobFile(immutable_options, column_family_id, has_ttl,
                expiration_range_header, expiration_range_footer,
                blob_file_number, keys, blobs, compression, blob_offsets,
                blob_sizes);
  if (blob_offset) {
    *blob_offset = blob_offsets[0];
  }
  if (blob_size) {
    *blob_size = blob_sizes[0];
  }
}

// A stored-byte read request for the value at `offset` of a normal blob
// file. `user_key_size` is the size of the key in the value's record.
StoredNormalBlobReadRequest MakeStoredNormalRequest(
    uint64_t offset, uint64_t stored_value_size, uint64_t user_key_size,
    CompressionType compression, Slice* stored_payload, Status* status) {
  StoredNormalBlobReadRequest request;
  request.offset = offset;
  request.stored_value_size = stored_value_size;
  request.user_key_size = user_key_size;
  request.compression = compression;
  request.stored_payload = stored_payload;
  request.status = status;
  return request;
}

struct RelocationTestRecord {
  uint64_t origin_file_number;
  uint64_t original_value_offset;
  Slice stored_payload;
  CompressionType compression;
};

void WriteRelocationFile(
    const ImmutableOptions& immutable_options,
    const MutableCFOptions& mutable_cf_options,
    const BlockBasedTableOptions& table_options, uint32_t column_family_id,
    uint64_t blob_file_number, const std::vector<RelocationTestRecord>& records,
    BlobRelocationFileMetadata* metadata, uint64_t* file_size,
    bool streaming = false,
    const std::vector<uint32_t>* record_checksums = nullptr) {
  assert(metadata != nullptr);
  assert(file_size != nullptr);
  // With `record_checksums`, record i gets the checksum record_checksums[i],
  // given to the builder like indirect blob GC does after it checked a value.
  assert(record_checksums == nullptr ||
         (!streaming && record_checksums->size() == records.size()));
  const std::string file_path =
      BlobFileName(immutable_options.cf_paths.front().path, blob_file_number);
  std::unique_ptr<FSWritableFile> file;
  ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                  &file, /*dbg=*/nullptr));
  std::unique_ptr<WritableFileWriter> writer =
      std::make_unique<WritableFileWriter>(
          std::move(file), file_path, FileOptions(), immutable_options.clock);

  const InternalKeyComparator comparator(BytewiseComparator());
  std::unique_ptr<BlockBasedTableBuilder> builder;
  BlobRelocationTableFileInfo file_info;
  file_info.column_family_id = column_family_id;
  file_info.column_family_name = kDefaultColumnFamilyName;
  file_info.db_id = "test-db";
  file_info.db_session_id = "test-session";
  file_info.file_number = blob_file_number;
  ASSERT_OK(NewBlobRelocationTableBuilder(
      immutable_options, mutable_cf_options, table_options, ReadOptions(),
      WriteOptions(), comparator, file_info, writer.get(), &builder));
  for (size_t i = 0; i < records.size(); ++i) {
    const RelocationTestRecord& record = records[i];
    if (!streaming) {
      ASSERT_OK(builder->AddBlobRelocation(
          record.origin_file_number, record.original_value_offset,
          record.stored_payload, record.compression,
          record_checksums != nullptr ? &(*record_checksums)[i] : nullptr));
      continue;
    }
    // The streaming overload, with the payload in two chunks.
    const Slice payload = record.stored_payload;
    ASSERT_OK(builder->AddBlobRelocation(
        record.origin_file_number, record.original_value_offset, payload.size(),
        record.compression,
        [payload, record](const BlobChunkConsumer& consumer,
                          uint32_t* record_checksum) {
          const size_t half = payload.size() / 2;
          Status status = consumer(Slice(payload.data(), half));
          if (status.ok()) {
            status =
                consumer(Slice(payload.data() + half, payload.size() - half));
          }
          *record_checksum = BlobRelocationRecordChecksum(
              crc32c::Value(payload.data(), payload.size()), record.compression,
              record.origin_file_number, record.original_value_offset);
          return status;
        }));
  }
  // The file serves the file numbers of its origins, each added once.
  std::set<uint64_t> served;
  for (const RelocationTestRecord& record : records) {
    served.insert(record.origin_file_number);
  }
  for (uint64_t file_number : served) {
    ASSERT_OK(builder->AddBlobRelocationServedFile(file_number));
  }
  ASSERT_OK(builder->Finish());
  const TableProperties properties = builder->GetTableProperties();
  ASSERT_EQ(properties.comparator_name, BytewiseComparator()->Name());
  ASSERT_FALSE(properties.user_defined_timestamps_persisted);
  ASSERT_OK(builder->GetBlobRelocationFileMetadata(metadata));
  ASSERT_OK(writer->Close(IOOptions(), /*dbg=*/nullptr));
  ASSERT_OK(immutable_options.fs->GetFileSize(file_path, IOOptions(), file_size,
                                              /*dbg=*/nullptr));
}

// The decoded directory of a relocation file written by WriteRelocationFile.
BlobRelocationDirectory DecodeDirectory(
    const BlobRelocationFileMetadata& metadata) {
  BlobRelocationDirectory directory;
  EXPECT_OK(BlobRelocationDirectory::DecodeFrom(metadata.encoded_directory,
                                                &directory));
  return directory;
}

// The expected identity (BlobPhysicalFile) of a relocation file written by
// WriteRelocationFile.
BlobPhysicalFile RelocationPhysicalFile(
    uint64_t file_number, uint64_t file_size,
    const BlobRelocationFileMetadata& metadata) {
  return BlobPhysicalFile{BlobFileOpenInfo{file_number, Slice(), Slice()},
                          file_size, /*is_relocation=*/true, metadata.tail_size,
                          DecodeDirectory(metadata).directory_digest()};
}

// Sets a callback on `sync_point`, which passes the batched file reads
// (std::vector<FSReadRequest>*). The callback counts the calls in `*calls` and
// checks that the reads are sorted and do not overlap.
void ExpectSortedNonOverlappingReads(const char* sync_point,
                                     std::atomic<size_t>* calls) {
  SyncPoint::GetInstance()->SetCallBack(sync_point, [calls](void* arg) {
    const auto* const reads = static_cast<std::vector<FSReadRequest>*>(arg);
    ++*calls;
    for (size_t i = 1; i < reads->size(); ++i) {
      EXPECT_LE((*reads)[i - 1].offset + (*reads)[i - 1].len,
                (*reads)[i].offset);
    }
  });
}

// Opens `file` like BlobFileCache does, with a factory built from
// `table_options`.
Status OpenRelocationReader(
    const ImmutableOptions& immutable_options, const ReadOptions& read_options,
    const FileOptions& file_options, uint32_t column_family_id,
    const BlobPhysicalFile& file, const std::string& db_session_id,
    const BlockBasedTableOptions& table_options,
    CompressionManager* compression_manager,
    std::unique_ptr<BlobFileReader>* reader, bool pin_location_blocks = false) {
  std::unique_ptr<BlobRelocationFileReader> relocation;
  const Status s = BlobRelocationFileReader::Open(
      immutable_options, read_options, file_options,
      /*blob_file_read_hist=*/nullptr, column_family_id, file, db_session_id,
      std::make_shared<BlockBasedTableFactory>(
          MakeBlobRelocationTableOptions(table_options)),
      compression_manager, /*block_protection_bytes_per_key=*/0,
      pin_location_blocks, /*io_tracer=*/nullptr,
      /*block_cache_tracer=*/nullptr, &relocation);
  if (s.ok()) {
    reader->reset(new BlobFileReader(std::move(relocation)));
  }
  return s;
}

// Builds one relocation read request with named fields.
RelocationBlobReadRequest MakeRelocationRequest(
    const BlobIndex* blob_index, uint64_t range_offset, size_t range_length,
    Status* status, SameFileBlobStandaloneRead* output) {
  RelocationBlobReadRequest request;
  request.blob_index = blob_index;
  request.range_offset = range_offset;
  request.range_length = range_length;
  request.status = status;
  request.output = output;
  return request;
}

// Reads one value from a relocation file reader: a batch of one.
Status GetFromRelocationFile(const BlobFileReader& reader,
                             const ReadOptions& read_options,
                             const BlobIndex& blob_index, uint64_t range_offset,
                             size_t range_length, MemoryAllocator* allocator,
                             std::unique_ptr<BlobContents>* result,
                             uint64_t* bytes_read) {
  Status status;
  SameFileBlobStandaloneRead output;
  RelocationBlobReadRequest request = MakeRelocationRequest(
      &blob_index, range_offset, range_length, &status, &output);
  reader.relocation()->MultiGetBlob(read_options, allocator, /*num_reads=*/1,
                                    &request, bytes_read);
  *result = std::move(output.contents);
  return status;
}

}  // anonymous namespace

TEST(BlobRelocationDirectoryTest, ValidatesOrderingAndChecksums) {
  BlobRelocationDirectoryBuilder builder;
  ASSERT_OK(builder.Add(/*origin_file_number=*/10,
                        /*original_value_offset=*/2,
                        /*stored_value_size=*/3, kNoCompression));
  ASSERT_OK(builder.Add(/*origin_file_number=*/10,
                        /*original_value_offset=*/7,
                        /*stored_value_size=*/4, kNoCompression));
  ASSERT_OK(builder.Add(/*origin_file_number=*/20,
                        /*original_value_offset=*/1,
                        /*stored_value_size=*/5, kNoCompression));
  ASSERT_OK(builder.AddServedFile(/*file_number=*/30));
  ASSERT_TRUE(builder.AddServedFile(/*file_number=*/0).IsInvalidArgument());
  ASSERT_OK(builder.AddServedFile(/*file_number=*/10));
  ASSERT_OK(builder.AddServedFile(/*file_number=*/30));
  // Values of one origin must not overlap: 7 + 4 = 11 is the end of the last
  // value, so a value at 10 overlaps it. A value that starts exactly at the
  // end is fine (see the end-based gap in blob_relocation_file.h).
  {
    BlobRelocationDirectoryBuilder overlap;
    ASSERT_OK(overlap.Add(10, 7, 4, kNoCompression));
    ASSERT_TRUE(overlap.Add(10, 10, 1, kNoCompression).IsInvalidArgument());
    BlobRelocationDirectoryBuilder adjacent;
    ASSERT_OK(adjacent.Add(10, 7, 4, kNoCompression));
    ASSERT_OK(adjacent.Add(10, 11, 1, kNoCompression));
  }
  BlobRelocationDirectory directory;
  ASSERT_OK(builder.Finish(&directory));
  // Sorted and deduplicated.
  ASSERT_EQ(directory.served_file_numbers(), std::vector<uint64_t>({10, 30}));
  ASSERT_EQ(directory.origins().size(), 2U);
  ASSERT_EQ(directory.total_entries(), 3U);
  ASSERT_EQ(directory.total_record_bytes(),
            12U + 3U * kSimpleGen2BlobTrailerSize);
  ASSERT_NE(directory.Find(10), nullptr);
  ASSERT_EQ(directory.Find(99), nullptr);
  std::string encoded;
  directory.EncodeTo(&encoded);
  // ValidateForFileSize: the record bytes must fit in the file after the
  // prefix. With one 1000-byte record, the record bytes (1000 +
  // kSimpleGen2BlobTrailerSize = 1005) are larger than the encoded directory
  // (96 bytes), so the record-bytes check decides.
  BlobRelocationDirectoryBuilder large;
  ASSERT_OK(large.Add(10, 2, 1000, kNoCompression));
  ASSERT_OK(large.AddServedFile(10));
  BlobRelocationDirectory large_directory;
  ASSERT_OK(large.Finish(&large_directory));
  ASSERT_OK(large_directory.ValidateForFileSize(
      kBlobRelocationFilePrefixSize + large_directory.total_record_bytes()));
  ASSERT_TRUE(large_directory
                  .ValidateForFileSize(kBlobRelocationFilePrefixSize +
                                       large_directory.total_record_bytes() - 1)
                  .IsCorruption());
  ASSERT_OK(directory.ValidateForFileSize(encoded.size()));
  BlobRelocationDirectory decoded;
  ASSERT_OK(BlobRelocationDirectory::DecodeFrom(encoded, &decoded));
  ASSERT_EQ(decoded.directory_digest(), directory.directory_digest());
  ASSERT_EQ(decoded.served_file_numbers(), std::vector<uint64_t>({10, 30}));
  // The encoded directory must also fit in the file.
  ASSERT_TRUE(decoded.ValidateForFileSize(encoded.size() - 1).IsCorruption());

  // Re-seals an edited directory with valid digest and header CRC.
  constexpr size_t kDirectoryHeaderSize = 48;
  constexpr size_t kDirectoryDigestOffset = 40;
  constexpr size_t kHeaderChecksumOffset = 44;
  // The digest covers header bytes 8..39 (counts and totals) and the body.
  constexpr size_t kDigestedHeaderOffset = 8;
  const auto seal_header = [&](std::string* edited) {
    EncodeFixed32(edited->data() + kHeaderChecksumOffset,
                  crc32c::Value(edited->data(), kHeaderChecksumOffset));
  };
  const auto reseal = [&](std::string* edited) {
    const uint32_t header_crc =
        crc32c::Value(edited->data() + kDigestedHeaderOffset,
                      kDirectoryDigestOffset - kDigestedHeaderOffset);
    EncodeFixed32(
        edited->data() + kDirectoryDigestOffset,
        crc32c::Extend(header_crc, edited->data() + kDirectoryHeaderSize,
                       edited->size() - kDirectoryHeaderSize));
    seal_header(edited);
  };
  // The digest covers the totals: a changed total with a valid header CRC
  // but the old digest is rejected.
  {
    constexpr size_t kTotalEntriesOffset = 24;
    std::string other_totals = encoded;
    EncodeFixed64(other_totals.data() + kTotalEntriesOffset,
                  directory.total_entries() + 1);
    seal_header(&other_totals);
    const Status status =
        BlobRelocationDirectory::DecodeFrom(other_totals, &decoded);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("checksum mismatch"), std::string::npos)
        << status.ToString();
  }
  // Origin 10 has two entries, at offsets 2 and 7. Setting its last offset to
  // 2, equal to its first offset, leaves room for only one offset, so the
  // decoder rejects the entry.
  std::string impossible_cardinality = encoded;
  constexpr size_t kLastOffsetField = 16;
  EncodeFixed64(
      impossible_cardinality.data() + kDirectoryHeaderSize + kLastOffsetField,
      /*last_original_offset=*/2);
  reseal(&impossible_cardinality);
  ASSERT_TRUE(
      BlobRelocationDirectory::DecodeFrom(impossible_cardinality, &decoded)
          .IsCorruption());

  // A file must serve at least one old file number.
  BlobRelocationDirectoryBuilder no_source;
  ASSERT_OK(no_source.Add(10, 2, 3, kNoCompression));
  BlobRelocationDirectory unused;
  ASSERT_TRUE(no_source.Finish(&unused).IsInvalidArgument());
  BlobRelocationDirectoryBuilder one_source;
  ASSERT_OK(one_source.Add(10, 2, 3, kNoCompression));
  ASSERT_OK(one_source.AddServedFile(10));
  BlobRelocationDirectory single;
  ASSERT_OK(one_source.Finish(&single));
  std::string no_served;
  single.EncodeTo(&no_served);
  // Drop the only served file and set the served count to zero.
  constexpr size_t kServedCountOffset = 16;
  no_served.resize(no_served.size() - sizeof(uint64_t));
  EncodeFixed64(no_served.data() + kServedCountOffset, 0);
  reseal(&no_served);
  ASSERT_TRUE(
      BlobRelocationDirectory::DecodeFrom(no_served, &decoded).IsCorruption());
  // The size must match the counts exactly.
  std::string extra_bytes;
  single.EncodeTo(&extra_bytes);
  extra_bytes.append(sizeof(uint64_t), '\0');
  reseal(&extra_bytes);
  ASSERT_TRUE(BlobRelocationDirectory::DecodeFrom(extra_bytes, &decoded)
                  .IsCorruption());
  // Many origins, more than 1 MB of directory: there is no fixed limit.
  BlobRelocationDirectoryBuilder many_origins;
  for (uint64_t origin = 1; origin <= 30000; ++origin) {
    ASSERT_OK(many_origins.Add(origin, 0, 1, kNoCompression));
  }
  ASSERT_OK(many_origins.AddServedFile(1));
  BlobRelocationDirectory many;
  ASSERT_OK(many_origins.Finish(&many));
  ASSERT_EQ(many.origins().size(), 30000U);
  ASSERT_GT(many.encoded_size(), 1024U * 1024U);

  std::string checksum_corruption = encoded;
  checksum_corruption.back() ^= 1;
  ASSERT_TRUE(BlobRelocationDirectory::DecodeFrom(checksum_corruption, &decoded)
                  .IsCorruption());

  BlobRelocationDirectoryBuilder duplicate;
  ASSERT_OK(duplicate.Add(10, 2, 3, kNoCompression));
  ASSERT_TRUE(duplicate.Add(10, 2, 4, kNoCompression).IsInvalidArgument());
  BlobRelocationDirectoryBuilder unsorted;
  ASSERT_OK(unsorted.Add(20, 1, 3, kNoCompression));
  ASSERT_TRUE(unsorted.Add(10, 2, 4, kNoCompression).IsInvalidArgument());
  BlobRelocationDirectoryBuilder unsupported;
  ASSERT_TRUE(
      unsupported.Add(10, 2, 3, kCustomCompression80).IsInvalidArgument());

  // A rejected overflowing addition must not change the current origin.
  BlobRelocationDirectoryBuilder overflow;
  ASSERT_OK(overflow.Add(
      10, 2, std::numeric_limits<uint64_t>::max() - kSimpleGen2BlobTrailerSize,
      kNoCompression));
  ASSERT_TRUE(overflow.Add(10, 7, 1, kNoCompression).IsInvalidArgument());
  ASSERT_OK(overflow.AddServedFile(10));
  BlobRelocationDirectory after_overflow;
  ASSERT_OK(overflow.Finish(&after_overflow));
  ASSERT_EQ(after_overflow.total_entries(), 1U);

  // Header fields, at their byte offsets.
  constexpr size_t kOriginCountOffset = 8;
  // Counts that the input cannot hold, including a pair whose encoded size
  // would overflow.
  for (const auto& counts : std::vector<std::pair<uint64_t, uint64_t>>{
           {uint64_t{1} << 61, 1},
           {1, uint64_t{1} << 61},
           {std::numeric_limits<uint64_t>::max() / 40 + 1,
            std::numeric_limits<uint64_t>::max() / 8 + 1}}) {
    std::string huge = encoded;
    EncodeFixed64(huge.data() + kOriginCountOffset, counts.first);
    EncodeFixed64(huge.data() + kServedCountOffset, counts.second);
    reseal(&huge);
    ASSERT_TRUE(
        BlobRelocationDirectory::DecodeFrom(huge, &decoded).IsCorruption());
  }
  // Fewer bytes than the counts say.
  std::string short_body = encoded;
  short_body.resize(short_body.size() - sizeof(uint64_t));
  reseal(&short_body);
  ASSERT_TRUE(
      BlobRelocationDirectory::DecodeFrom(short_body, &decoded).IsCorruption());

  // Decode-level order checks, on directories edited after encoding: origins
  // must be increasing and served files increasing and non-zero.
  const auto with_served = [&](const std::vector<uint64_t>& served) {
    std::string edited = encoded;  // origins 10, 20; served 10, 30
    edited.resize(kDirectoryHeaderSize + 2 * 40);
    for (uint64_t file_number : served) {
      PutFixed64(&edited, file_number);
    }
    EncodeFixed64(edited.data() + kServedCountOffset, served.size());
    reseal(&edited);
    return edited;
  };
  ASSERT_OK(
      BlobRelocationDirectory::DecodeFrom(with_served({10, 30}), &decoded));
  for (const auto& served :
       std::vector<std::vector<uint64_t>>{{30, 10}, {10, 10}, {0, 10}}) {
    ASSERT_TRUE(
        BlobRelocationDirectory::DecodeFrom(with_served(served), &decoded)
            .IsCorruption());
  }
  for (const uint64_t second_origin : {uint64_t{10}, uint64_t{5}}) {
    std::string edited = encoded;
    EncodeFixed64(edited.data() + kDirectoryHeaderSize + 40, second_origin);
    reseal(&edited);
    ASSERT_TRUE(
        BlobRelocationDirectory::DecodeFrom(edited, &decoded).IsCorruption());
  }

  EXPECT_LT(EncodeBlobRelocationKey(10, 99), EncodeBlobRelocationKey(11, 1));
  uint64_t origin_file_number = 0;
  uint64_t original_value_offset = 0;
  ASSERT_OK(DecodeBlobRelocationKey(EncodeBlobRelocationKey(10, 99),
                                    &origin_file_number,
                                    &original_value_offset));
  EXPECT_EQ(origin_file_number, 10U);
  EXPECT_EQ(original_value_offset, 99U);
}

TEST(BlobRelocationLiveSetTest, DeduplicatesAndRejectsConflicts) {
  const auto make_reference = [](uint64_t offset, uint64_t stored_value_size,
                                 uint64_t record_bytes) {
    BlobReference reference;
    reference.encoding_class = BlobReferenceEncodingClass::kIndirectUnflattened;
    reference.generation_file_number = 10;
    reference.origin_file_number = 10;
    reference.original_value_offset = offset;
    reference.stored_value_size = stored_value_size;
    reference.record_bytes = record_bytes;
    reference.compression = kNoCompression;
    return reference;
  };

  const BlobReference first = make_reference(/*offset=*/100,
                                             /*stored_value_size=*/20,
                                             /*record_bytes=*/40);
  const BlobReference second = make_reference(/*offset=*/200,
                                              /*stored_value_size=*/30,
                                              /*record_bytes=*/50);
  BlobRelocationLiveSet live_set{std::shared_ptr<CacheReservationManager>(),
                                 /*generation_numbers=*/{10}};
  ASSERT_OK(live_set.Add({second, first}));
  ASSERT_OK(live_set.Add({first}));
  ASSERT_OK(live_set.Finalize());
  ASSERT_EQ(live_set.references().size(), 2U);
  EXPECT_EQ(live_set.references()[0].original_value_offset, 100U);
  EXPECT_EQ(live_set.references()[1].original_value_offset, 200U);
  EXPECT_EQ(live_set.live_stored_value_bytes(), 50U);
  EXPECT_EQ(live_set.live_record_bytes(), 90U);
  ASSERT_EQ(live_set.origin_runs().size(), 1U);
  EXPECT_EQ(live_set.origin_runs()[0].origin_file_number, 10U);

  // Copies of one identity that differ in the stored size conflict. The
  // record bytes grow with the stored size, so record_overhead stays the same.
  BlobReference conflict = first;
  ++conflict.stored_value_size;
  ++conflict.record_bytes;
  BlobRelocationLiveSet conflicting_set{
      std::shared_ptr<CacheReservationManager>(), /*generation_numbers=*/{10}};
  ASSERT_OK(conflicting_set.Add({first, conflict}));
  ASSERT_TRUE(conflicting_set.Finalize().IsCorruption());

  // Copies that differ only in the compression type also conflict.
  BlobReference compression_conflict = first;
  compression_conflict.compression = kSnappyCompression;
  BlobRelocationLiveSet compression_conflict_set{
      std::shared_ptr<CacheReservationManager>(), /*generation_numbers=*/{10}};
  ASSERT_OK(compression_conflict_set.Add({compression_conflict, first}));
  ASSERT_TRUE(compression_conflict_set.Finalize().IsCorruption());

  // The set's generation numbers are the ones it was read for. Each reference
  // also has an encoding class: unflattened when generation == origin,
  // flattened otherwise. Add() rejects a reference under another generation
  // number, or one whose class does not match its generation number.
  BlobRelocationLiveSet checked_set{std::shared_ptr<CacheReservationManager>(),
                                    /*generation_numbers=*/{10}};
  BlobReference other_name = first;
  other_name.origin_file_number = other_name.generation_file_number = 11;
  ASSERT_TRUE(checked_set.Add({other_name}).IsCorruption());

  BlobReference wrong_class = first;
  wrong_class.encoding_class = BlobReferenceEncodingClass::kIndirectFlattened;
  ASSERT_TRUE(checked_set.Add({wrong_class}).IsCorruption());

  // A relocation input 20 has two generation numbers: 20 itself (flattened
  // references of origins 5 and 10) and old file 10, which is routed to it
  // (unflattened references). A value referenced under both generation numbers
  // is kept once. The set is sorted by (origin, original offset) and has one
  // run per origin.
  BlobRelocationLiveSet input_set{std::shared_ptr<CacheReservationManager>(),
                                  /*generation_numbers=*/{10, 20}};
  BlobReference flattened = first;
  flattened.encoding_class = BlobReferenceEncodingClass::kIndirectFlattened;
  flattened.generation_file_number = 20;
  flattened.record_bytes = flattened.stored_value_size + 8;
  BlobReference other_origin = flattened;
  other_origin.origin_file_number = 5;
  other_origin.original_value_offset = 300;
  ASSERT_OK(input_set.Add({flattened, second, other_origin, first}));
  ASSERT_OK(input_set.Finalize());
  ASSERT_EQ(input_set.references().size(), 3U);
  EXPECT_EQ(input_set.references()[0].origin_file_number, 5U);
  EXPECT_EQ(input_set.references()[1].original_value_offset, 100U);
  EXPECT_EQ(input_set.references()[2].original_value_offset, 200U);
  ASSERT_EQ(input_set.origin_runs().size(), 2U);
  EXPECT_EQ(input_set.origin_runs()[0].origin_file_number, 5U);
  EXPECT_EQ(input_set.origin_runs()[0].end, 1U);
  EXPECT_EQ(input_set.origin_runs()[1].origin_file_number, 10U);
  EXPECT_EQ(input_set.origin_runs()[1].begin, 1U);
  EXPECT_EQ(input_set.origin_runs()[1].end, 3U);
}

TEST(BlobRelocationLiveSetTest, ReservesExactCapacity) {
  BlobRelocationLiveSet live_set{std::shared_ptr<CacheReservationManager>(),
                                 /*generation_numbers=*/{10}};
  ASSERT_OK(live_set.Reserve(1000));
  EXPECT_EQ(live_set.TEST_ReservedMemory(),
            1000 * sizeof(BlobRelocationLiveValue));
}

TEST(BlobRelocationLiveSetTest, TruncateOnlyDrops) {
  // A batch read of references calls Truncate() to drop what a failed request
  // appended. Truncate() must never add values: a size above the current one
  // leaves the set unchanged.
  BlobRelocationLiveSet live_set{std::shared_ptr<CacheReservationManager>(),
                                 /*generation_numbers=*/{10}};
  live_set.Truncate(3);
  EXPECT_EQ(live_set.size(), 0U);

  BlobReference reference;
  reference.encoding_class = BlobReferenceEncodingClass::kIndirectUnflattened;
  reference.generation_file_number = 10;
  reference.origin_file_number = 10;
  reference.original_value_offset = 100;
  reference.stored_value_size = 20;
  reference.record_bytes = 60;
  reference.compression = kNoCompression;
  BlobReference second = reference;
  second.original_value_offset = 200;
  ASSERT_OK(live_set.Add({reference, second}));
  live_set.Truncate(3);
  EXPECT_EQ(live_set.size(), 2U);
  live_set.Truncate(1);
  ASSERT_EQ(live_set.size(), 1U);
  EXPECT_EQ(live_set.references()[0].original_value_offset, 100U);
}

TEST(BlobRelocationLiveSetTest, RelocationInputUsesTrailerRecordBytes) {
  // Example: relocation input 20 has generation numbers {10, 20}, because old
  // normal blob file 10 is routed to it. An unflattened reference under
  // generation number 10 carries the record bytes of file 10: a 20-byte value
  // plus the 32-byte blob log record header and an 8-byte key, 60 bytes. The
  // value is in relocation file 20, where its record is the value plus the
  // trailer, so the live set counts 20 + kSimpleGen2BlobTrailerSize bytes.
  BlobReference reference;
  reference.encoding_class = BlobReferenceEncodingClass::kIndirectUnflattened;
  reference.generation_file_number = 10;
  reference.origin_file_number = 10;
  reference.original_value_offset = 0;
  reference.stored_value_size = 20;
  reference.record_bytes = 60;
  reference.compression = kNoCompression;
  BlobRelocationLiveSet relocation_input{
      std::shared_ptr<CacheReservationManager>(),
      /*generation_numbers=*/{10, 20}};
  ASSERT_OK(relocation_input.Add({reference}));
  ASSERT_OK(relocation_input.Finalize());
  EXPECT_EQ(relocation_input.live_record_bytes(),
            20 + kSimpleGen2BlobTrailerSize);
  EXPECT_EQ(relocation_input.live_stored_value_bytes(), 20U);

  // Normal input 10 has only its own file number, and the value is in file 10,
  // so the reference keeps its record bytes.
  BlobRelocationLiveSet normal_input{std::shared_ptr<CacheReservationManager>(),
                                     /*generation_numbers=*/{10}};
  ASSERT_OK(normal_input.Add({reference}));
  ASSERT_OK(normal_input.Finalize());
  EXPECT_EQ(normal_input.live_record_bytes(), 60U);
}

TEST(BlobRelocationLiveSetTest, RecordOverheadConflictOnlyInNormalInput) {
  // GC reads a value of a normal blob file as its whole blob log record, which
  // starts at original offset - record_overhead. Example: value at offset 100
  // of normal file 10, 20 bytes, with a 32-byte record header and an 8-byte
  // key (record_bytes 60). A second copy says the key is 9 bytes (record_bytes
  // 61). The two copies give different record starts, so the exact SST
  // metadata is corrupt.
  BlobReference reference;
  reference.encoding_class = BlobReferenceEncodingClass::kIndirectUnflattened;
  reference.generation_file_number = 10;
  reference.origin_file_number = 10;
  reference.original_value_offset = 100;
  reference.stored_value_size = 20;
  reference.record_bytes = 60;
  reference.compression = kNoCompression;
  BlobReference other_overhead = reference;
  other_overhead.record_bytes = 61;

  // Normal input 10 has one generation number: Finalize() rejects the copies.
  BlobRelocationLiveSet normal_input{std::shared_ptr<CacheReservationManager>(),
                                     /*generation_numbers=*/{10}};
  ASSERT_OK(normal_input.Add({reference, other_overhead}));
  const Status s = normal_input.Finalize();
  ASSERT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_NE(s.ToString().find("Conflicting metadata"), std::string::npos)
      << s.ToString();

  // Relocation input 20 has generation numbers {10, 20}. Append() replaces
  // each record_overhead with the trailer size, so the copies agree and the
  // value is kept once.
  BlobRelocationLiveSet relocation_input{
      std::shared_ptr<CacheReservationManager>(),
      /*generation_numbers=*/{10, 20}};
  ASSERT_OK(relocation_input.Add({reference, other_overhead}));
  ASSERT_OK(relocation_input.Finalize());
  ASSERT_EQ(relocation_input.references().size(), 1U);
  EXPECT_EQ(relocation_input.references()[0].record_overhead,
            kSimpleGen2BlobTrailerSize);
  EXPECT_EQ(relocation_input.live_record_bytes(),
            20 + kSimpleGen2BlobTrailerSize);
}

TEST(BlobRelocationMemoryTrackerTest, LiveSetsShareOneBudget) {
  // The budget is 64 MB (kMaxBytes). Example shares: 40 MB, then 30 MB.
  constexpr size_t kMB = size_t{1} << 20;
  std::shared_ptr<BlobRelocationMemoryTracker> tracker =
      std::make_shared<BlobRelocationMemoryTracker>(
          std::shared_ptr<CacheReservationManager>(),
          BlobRelocationMemoryTracker::kMaxBytes);
  size_t first_share = 0;
  size_t second_share = 0;
  ASSERT_OK(tracker->SetReservation(&first_share, 40 * kMB));
  // 40 MB + 30 MB is over the budget. The failed request changes nothing.
  ASSERT_TRUE(tracker->SetReservation(&second_share, 30 * kMB).IsMemoryLimit());
  EXPECT_EQ(second_share, 0U);
  EXPECT_EQ(tracker->reserved_bytes(), 40 * kMB);
  // A share larger than the total is a broken caller.
  size_t broken_share = 50 * kMB;
  ASSERT_TRUE(tracker->SetReservation(&broken_share, 0).IsCorruption());

  // Live sets that use the tracker add their capacity to the same total, and
  // ReleaseWorkingMemory() gives it back.
  BlobRelocationLiveSet live_set{tracker, /*generation_numbers=*/{10}};
  ASSERT_OK(live_set.Reserve(1000));
  EXPECT_EQ(tracker->reserved_bytes(),
            40 * kMB + 1000 * sizeof(BlobRelocationLiveValue));
  ASSERT_OK(live_set.ReleaseWorkingMemory());
  EXPECT_EQ(tracker->reserved_bytes(), 40 * kMB);
  EXPECT_EQ(live_set.TEST_ReservedMemory(), 0U);

  // After the first share is released, the second one fits.
  ASSERT_OK(tracker->SetReservation(&first_share, 0));
  ASSERT_OK(tracker->SetReservation(&second_share, 30 * kMB));
  EXPECT_EQ(tracker->reserved_bytes(), 30 * kMB);
  ASSERT_OK(tracker->SetReservation(&second_share, 0));
}

TEST(BlobRelocationMemoryTrackerTest, UsesGivenBudget) {
  // The constructor sets the budget. Example budget: 100 bytes, far below
  // kMaxBytes.
  BlobRelocationMemoryTracker tracker{
      std::shared_ptr<CacheReservationManager>(), /*max_bytes=*/100};
  EXPECT_EQ(tracker.max_bytes(), 100U);
  size_t share = 0;
  ASSERT_TRUE(tracker.SetReservation(&share, 101).IsMemoryLimit());
  EXPECT_EQ(tracker.reserved_bytes(), 0U);
  ASSERT_OK(tracker.SetReservation(&share, 100));
  EXPECT_EQ(tracker.reserved_bytes(), 100U);
}

TEST(BlobRelocationPackingTest, FirstFitDecreasingIsDeterministicAndWhole) {
  const std::vector<BlobRelocationPackingItem> items{
      {/*input_file_number=*/300, /*estimated_bytes=*/40, {30}},
      {/*input_file_number=*/100, /*estimated_bytes=*/60, {10}},
      {/*input_file_number=*/200, /*estimated_bytes=*/40, {20}},
      {/*input_file_number=*/400, /*estimated_bytes=*/30, {40, 41}}};
  std::vector<BlobRelocationPackingBin> bins;
  ASSERT_OK(PlanBlobRelocationPacking(items, /*target_output_bytes=*/100,
                                      /*max_outputs=*/3, &bins));
  ASSERT_EQ(bins.size(), 2U);
  EXPECT_EQ(bins[0].item_indexes, (std::vector<size_t>{1, 2}));
  EXPECT_EQ(bins[0].estimated_bytes, 100U);
  EXPECT_EQ(bins[1].item_indexes, (std::vector<size_t>{0, 3}));
  EXPECT_EQ(bins[1].estimated_bytes, 70U);

  // Two inputs that hold the same origin never share an output (a defensive
  // check), because an output holds one entry per (origin, original offset).
  const std::vector<BlobRelocationPackingItem> shared_origin{
      {/*input_file_number=*/100, /*estimated_bytes=*/30, {10, 11}},
      {/*input_file_number=*/200, /*estimated_bytes=*/20, {11, 12}},
      {/*input_file_number=*/300, /*estimated_bytes=*/10, {13}}};
  ASSERT_OK(PlanBlobRelocationPacking(shared_origin,
                                      /*target_output_bytes=*/100,
                                      /*max_outputs=*/3, &bins));
  ASSERT_EQ(bins.size(), 2U);
  EXPECT_EQ(bins[0].item_indexes, (std::vector<size_t>{0, 2}));
  EXPECT_EQ(bins[1].item_indexes, (std::vector<size_t>{1}));

  // An input larger than the target gets an output of its own.
  const std::vector<BlobRelocationPackingItem> oversized{
      {/*input_file_number=*/100, /*estimated_bytes=*/250, {10}},
      {/*input_file_number=*/200, /*estimated_bytes=*/20, {20}}};
  ASSERT_OK(PlanBlobRelocationPacking(oversized, /*target_output_bytes=*/100,
                                      /*max_outputs=*/3, &bins));
  ASSERT_EQ(bins.size(), 2U);
  EXPECT_EQ(bins[0].item_indexes, (std::vector<size_t>{0}));
  EXPECT_EQ(bins[0].estimated_bytes, 250U);

  // Inputs that need more than max_outputs outputs get MemoryLimit. A zero
  // target output size is InvalidArgument.
  ASSERT_TRUE(PlanBlobRelocationPacking(items, /*target_output_bytes=*/50,
                                        /*max_outputs=*/2, &bins)
                  .IsMemoryLimit());
  ASSERT_TRUE(PlanBlobRelocationPacking(items, /*target_output_bytes=*/0,
                                        /*max_outputs=*/2, &bins)
                  .IsInvalidArgument());
}

class BlobFileReaderTest : public testing::Test {
 protected:
  BlobFileReaderTest() { mock_env_.reset(MockEnv::Create(Env::Default())); }
  std::unique_ptr<Env> mock_env_;
};

TEST_F(BlobFileReaderTest, RelocationTableBuilderChecksServedFilesAndOrigins) {
  // A relocation file serves at least one old file number, and every origin
  // and every served file number is older than the file.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationBuilderChecks"),
      0);
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint64_t kFileNumber = 300;
  // kNewerOriginStreaming is kNewerOrigin through the streaming
  // AddBlobRelocation() overload.
  enum class Mode {
    kNoServedFile,
    kServesItself,
    kNewerOrigin,
    kNewerOriginStreaming
  };
  for (const Mode mode : {Mode::kNoServedFile, Mode::kServesItself,
                          Mode::kNewerOrigin, Mode::kNewerOriginStreaming}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const std::string file_path =
        BlobFileName(immutable_options.cf_paths.front().path, kFileNumber);
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                    &file, /*dbg=*/nullptr));
    WritableFileWriter writer(std::move(file), file_path, FileOptions(),
                              immutable_options.clock);
    const InternalKeyComparator comparator(BytewiseComparator());
    std::unique_ptr<BlockBasedTableBuilder> builder;
    BlobRelocationTableFileInfo file_info;
    file_info.column_family_id = 1;
    file_info.column_family_name = kDefaultColumnFamilyName;
    file_info.db_id = "test-db";
    file_info.db_session_id = "test-session";
    file_info.file_number = kFileNumber;
    ASSERT_OK(NewBlobRelocationTableBuilder(
        immutable_options, mutable_cf_options, table_options, ReadOptions(),
        WriteOptions(), comparator, file_info, &writer, &builder));
    const bool newer_origin =
        mode == Mode::kNewerOrigin || mode == Mode::kNewerOriginStreaming;
    const uint64_t origin = newer_origin ? 400 : 100;
    const Slice value("value");
    const Status added =
        mode == Mode::kNewerOriginStreaming
            ? builder->AddBlobRelocation(
                  origin, 10, value.size(), kNoCompression,
                  [value](const BlobChunkConsumer& consumer,
                          uint32_t* record_checksum) {
                    *record_checksum = 0;
                    return consumer(value);
                  })
            : builder->AddBlobRelocation(origin, 10, value, kNoCompression,
                                         /*record_checksum=*/nullptr);
    if (newer_origin) {
      ASSERT_TRUE(added.IsInvalidArgument()) << added.ToString();
      // The builder is failed too, so it cannot finish a file that the reader
      // would reject.
      ASSERT_FALSE(builder->Finish().ok());
      continue;
    }
    ASSERT_OK(added);
    if (mode == Mode::kServesItself) {
      ASSERT_TRUE(builder->AddBlobRelocationServedFile(kFileNumber)
                      .IsInvalidArgument());
      builder->Abandon();
      continue;
    }
    ASSERT_FALSE(builder->Finish().ok());
    BlobRelocationFileMetadata metadata;
    ASSERT_FALSE(builder->GetBlobRelocationFileMetadata(&metadata).ok());
  }
}

TEST_F(BlobFileReaderTest, RelocationStreamFailureLeavesNoRecord) {
  // A streaming source gives its bytes to the file before its final check
  // ends, so a check can fail after payload bytes are in the file. The record
  // must then stay unreadable: the builder writes no trailer and no location
  // entry, and it fails, so the file never finishes. The two cases are a
  // source that fails after part of the payload, and a source that delivers
  // the whole payload and then fails (for example, a bad checksum found at the
  // end).
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationStreamFailure"),
      0);
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint64_t kFileNumber = 300;
  const Slice value("value");
  for (const size_t delivered : {size_t{3}, value.size()}) {
    SCOPED_TRACE(delivered);
    const std::string file_path =
        BlobFileName(immutable_options.cf_paths.front().path, kFileNumber);
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                    &file, /*dbg=*/nullptr));
    WritableFileWriter writer(std::move(file), file_path, FileOptions(),
                              immutable_options.clock);
    const InternalKeyComparator comparator(BytewiseComparator());
    std::unique_ptr<BlockBasedTableBuilder> builder;
    BlobRelocationTableFileInfo file_info;
    file_info.column_family_id = 1;
    file_info.column_family_name = kDefaultColumnFamilyName;
    file_info.db_id = "test-db";
    file_info.db_session_id = "test-session";
    file_info.file_number = kFileNumber;
    ASSERT_OK(NewBlobRelocationTableBuilder(
        immutable_options, mutable_cf_options, table_options, ReadOptions(),
        WriteOptions(), comparator, file_info, &writer, &builder));
    ASSERT_OK(builder->AddBlobRelocationServedFile(200));
    ASSERT_OK(builder->AddBlobRelocation(100, 10, value, kNoCompression,
                                         /*record_checksum=*/nullptr));
    const uint64_t size_before = writer.GetFileSize();
    const Status added = builder->AddBlobRelocation(
        100, 20, value.size(), kNoCompression,
        [&](const BlobChunkConsumer& consumer, uint32_t* record_checksum) {
          *record_checksum = 0;
          Status s = consumer(Slice(value.data(), delivered));
          if (!s.ok()) {
            return s;
          }
          return Status::Corruption("Test source check failed");
        });
    ASSERT_TRUE(added.IsCorruption()) << added.ToString();
    // Only the delivered payload bytes reach the file: no trailer follows.
    ASSERT_EQ(writer.GetFileSize(), size_before + delivered);
    ASSERT_TRUE(builder->status().IsCorruption());
    ASSERT_FALSE(builder->Finish().ok());
    BlobRelocationFileMetadata metadata;
    ASSERT_FALSE(builder->GetBlobRelocationFileMetadata(&metadata).ok());
  }
}

TEST(BlobRelocationKeyTest, BufferEncodingMatchesStringEncoding) {
  for (const auto& [origin, offset] :
       std::vector<std::pair<uint64_t, uint64_t>>{
           {1, 0}, {42, 123456}, {0x3fffffffffffffff, ~uint64_t{0}}}) {
    char buffer[kBlobRelocationKeySize];
    EncodeBlobRelocationKeyTo(origin, offset, buffer);
    EXPECT_EQ(Slice(buffer, sizeof(buffer)),
              Slice(EncodeBlobRelocationKey(origin, offset)));
  }
}

TEST(BlobRelocationGroupTest, RoundTripAndFind) {
  // Values at original offsets 10, 25 and 1000, with record offsets that
  // follow each other (stored size + 5 trailer bytes).
  const std::array<BlobRelocationGroupValue, 3> values{
      {{10, 7}, {25, 100}, {1000, 1}}};
  std::string encoded;
  EncodeBlobRelocationGroup(/*first_record_offset=*/8, values.data(),
                            values.size(), &encoded);
  BlobRelocationGroup group;
  ASSERT_OK(DecodeBlobRelocationGroup(encoded, 1000, &group));
  ASSERT_EQ(group.count, 3U);
  const uint64_t expected_record_offsets[] = {8, 8 + 7 + 5,
                                              8 + 7 + 5 + 100 + 5};
  for (size_t i = 0; i < values.size(); ++i) {
    const BlobRelocationGroup::Value* found =
        group.Find(values[i].original_value_offset);
    ASSERT_NE(found, nullptr) << i;
    EXPECT_EQ(found->stored_value_size, values[i].stored_value_size);
    EXPECT_EQ(found->record_offset, expected_record_offsets[i]);
  }
  for (uint64_t absent : {0, 9, 11, 26, 999, 1001}) {
    EXPECT_EQ(group.Find(absent), nullptr) << absent;
  }
  // The key must hold the last value's offset.
  EXPECT_TRUE(DecodeBlobRelocationGroup(encoded, 25, &group).IsCorruption());

  // The gap is counted from the end of the value before. A value at offset 0,
  // an adjacent value (gap 0) and a large gap round-trip:
  // - offset 0, size 7: gap 0 (the end before the first value is 0);
  // - offset 7, size 3: gap 0 (the first value ends at 7);
  // - offset 1000000, size 1: gap 1000000 - 10 (the second value ends at 10).
  const std::array<BlobRelocationGroupValue, 3> edge_values{
      {{0, 7}, {7, 3}, {1000000, 1}}};
  EncodeBlobRelocationGroup(/*first_record_offset=*/8, edge_values.data(),
                            edge_values.size(), &encoded);
  std::string expected;
  PutVarint32(&expected, 3);
  PutVarint64(&expected, 8);
  for (const auto& [gap, size] : std::vector<std::pair<uint64_t, uint64_t>>{
           {0, 7}, {0, 3}, {1000000 - 10, 1}}) {
    PutVarint64(&expected, gap);
    PutVarint64(&expected, size);
  }
  EXPECT_EQ(encoded, expected);
  ASSERT_OK(DecodeBlobRelocationGroup(encoded, 1000000, &group));
  ASSERT_EQ(group.count, 3U);
  for (const BlobRelocationGroupValue& value : edge_values) {
    const BlobRelocationGroup::Value* found =
        group.Find(value.original_value_offset);
    ASSERT_NE(found, nullptr) << value.original_value_offset;
    EXPECT_EQ(found->stored_value_size, value.stored_value_size);
  }

  // A full group of kBlobRelocationGroupSize values.
  std::vector<BlobRelocationGroupValue> full;
  for (size_t i = 0; i < kBlobRelocationGroupSize; ++i) {
    full.push_back({100 + i * 50, 40});
  }
  EncodeBlobRelocationGroup(8, full.data(), full.size(), &encoded);
  ASSERT_OK(DecodeBlobRelocationGroup(
      encoded, full.back().original_value_offset, &group));
  EXPECT_EQ(group.count, kBlobRelocationGroupSize);
}

TEST(BlobRelocationGroupTest, RejectsMalformedEntries) {
  // Each case builds a raw entry value; all must fail with Corruption.
  const auto raw = [](uint32_t count, uint64_t first_record_offset,
                      const std::vector<std::pair<uint64_t, uint64_t>>& pairs,
                      const std::string& extra = std::string()) {
    std::string value;
    PutVarint32(&value, count);
    PutVarint64(&value, first_record_offset);
    for (const auto& pair : pairs) {
      PutVarint64(&value, pair.first);
      PutVarint64(&value, pair.second);
    }
    value.append(extra);
    return value;
  };
  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  struct Case {
    const char* name;
    std::string value;
    uint64_t last_offset;
  };
  std::vector<std::pair<uint64_t, uint64_t>> too_many;
  for (size_t i = 0; i <= kBlobRelocationGroupSize; ++i) {
    too_many.emplace_back(1, 1);
  }
  const std::vector<Case> cases{
      {"empty", std::string(), 10},
      {"count 0", raw(0, 8, {}), 0},
      {"count 33", raw(kBlobRelocationGroupSize + 1, 8, too_many),
       kBlobRelocationGroupSize + 1},
      {"value end overflow", raw(2, 8, {{kMax, 1}, {1, 1}}), 0},
      {"gap overflow", raw(2, 8, {{10, 1}, {kMax, 1}}), 0},
      {"size 0", raw(1, 8, {{10, 0}}), 10},
      {"size too large", raw(1, 8, {{10, kMaxSimpleGen2BlobPayloadSize + 1}}),
       10},
      {"record offset overflow", raw(2, kMax - 3, {{10, 1}, {5, 1}}), 16},
      {"truncated", raw(2, 8, {{10, 1}}), 10},
      {"extra bytes", raw(1, 8, {{10, 1}}, "x"), 10},
      {"last offset mismatch", raw(1, 8, {{10, 1}}), 11},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    BlobRelocationGroup group;
    EXPECT_TRUE(DecodeBlobRelocationGroup(c.value, c.last_offset, &group)
                    .IsCorruption());
  }
}

TEST(BlobRelocationGroupTest, DecoderFuzz) {
  // Random truncations and byte flips of valid entries must give OK or
  // Corruption, never a crash, and an OK result keeps the decoder rules.
  constexpr uint32_t kSeed = 301;
  SCOPED_TRACE(kSeed);
  Random random(kSeed);
  for (int round = 0; round < 2000; ++round) {
    std::vector<BlobRelocationGroupValue> values;
    const size_t count = 1 + random.Uniform(kBlobRelocationGroupSize);
    // Each value after the first starts 0..63 bytes after the end of the value
    // before.
    uint64_t end = random.Uniform(1000);
    for (size_t i = 0; i < count; ++i) {
      const uint64_t offset = end + random.Uniform(64);
      const uint64_t size = 1 + random.Uniform(4096);
      values.push_back({offset, size});
      end = offset + size;
    }
    std::string encoded;
    EncodeBlobRelocationGroup(8 + random.Uniform(1 << 20), values.data(),
                              values.size(), &encoded);
    if (random.OneIn(2)) {
      encoded.resize(random.Uniform(static_cast<int>(encoded.size())));
    } else {
      encoded[random.Uniform(static_cast<int>(encoded.size()))] ^=
          static_cast<char>(1 + random.Uniform(255));
    }
    BlobRelocationGroup group;
    const Status status = DecodeBlobRelocationGroup(
        encoded, values.back().original_value_offset, &group);
    if (status.ok()) {
      ASSERT_GE(group.count, 1U);
      ASSERT_LE(group.count, kBlobRelocationGroupSize);
      for (size_t i = 0; i < group.count; ++i) {
        ASSERT_GE(group.values[i].stored_value_size, 1U);
        ASSERT_TRUE(i == 0 || group.values[i].original_value_offset >
                                  group.values[i - 1].original_value_offset);
      }
    } else {
      ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    }
  }
}

TEST_F(BlobFileReaderTest, RelocationLocationEntriesCoverGroupsOfOneOrigin) {
  // Origin 100 has 70 values (groups of 32, 32 and 6), origin 101 has 32 (one
  // full group) and origin 102 has 1. Every value reads back, offsets that
  // are not in the file give "entry is missing", the table has one entry per
  // group, and a batch decodes each location entry once.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "RelocationLocationEntries"), 0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.checksum = kCRC32c;
  table_options.block_cache = NewLRUCache(8 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 400;
  const std::vector<std::pair<uint64_t, int>> origins{
      {100, 70}, {101, 32}, {102, 1}};
  std::vector<std::string> payloads;
  std::vector<RelocationTestRecord> records;
  for (const auto& origin : origins) {
    for (int i = 0; i < origin.second; ++i) {
      payloads.push_back("value-" + std::to_string(origin.first) + "-" +
                         std::to_string(i));
    }
  }
  size_t next = 0;
  for (const auto& origin : origins) {
    for (int i = 0; i < origin.second; ++i) {
      records.push_back({origin.first, static_cast<uint64_t>(10 + i * 100),
                         payloads[next++], kNoCompression});
    }
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(), column_family_id,
      RelocationPhysicalFile(relocation_file_number, file_size, metadata),
      /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader));
  ASSERT_EQ(reader->relocation()->total_entries(), records.size());

  const auto make_index = [](uint64_t origin, uint64_t offset,
                             const std::string& payload, BlobIndex* index) {
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(&encoded, origin,
                                  {.origin_file_number = origin,
                                   .original_value_offset = offset,
                                   .stored_value_size = payload.size(),
                                   .compression = kNoCompression});
    ASSERT_OK(index->DecodeFrom(encoded));
  };
  std::vector<BlobIndex> indexes(records.size());
  for (size_t i = 0; i < records.size(); ++i) {
    make_index(records[i].origin_file_number, records[i].original_value_offset,
               payloads[i], &indexes[i]);
  }
  std::atomic<int> decodes{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlobRelocationFileReader::CheckEntry:Decode",
      [&](void*) { decodes.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  const auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  // The first 32 values of origin 100 are one group: one decode for the
  // batch.
  {
    std::vector<SameFileBlobStandaloneRead> outputs(32);
    std::vector<Status> statuses(32);
    std::vector<RelocationBlobReadRequest> requests;
    for (size_t i = 0; i < 32; ++i) {
      requests.push_back(MakeRelocationRequest(&indexes[i], 0, kWholeBlobLength,
                                               &statuses[i], &outputs[i]));
    }
    reader->relocation()->MultiGetBlob(ReadOptions(), /*allocator=*/nullptr,
                                       requests.size(), requests.data(),
                                       /*bytes_read=*/nullptr);
    for (size_t i = 0; i < 32; ++i) {
      ASSERT_OK(statuses[i]) << i;
      EXPECT_EQ(outputs[i].contents->data(), payloads[i]) << i;
    }
    EXPECT_EQ(decodes.load(), 1);
  }
  for (size_t i = 0; i < records.size(); ++i) {
    std::unique_ptr<BlobContents> value;
    ASSERT_OK(GetFromRelocationFile(*reader, ReadOptions(), indexes[i],
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr))
        << i;
    EXPECT_EQ(value->data(), payloads[i]) << i;
  }
  // Absent offsets: inside a group, between groups, after the last value of
  // an origin, before the first value, and an origin the file does not hold.
  const std::vector<std::pair<uint64_t, uint64_t>> absent{
      {100, 15}, {100, 3115}, {100, 6915}, {101, 5}, {102, 11}, {103, 10}};
  for (const auto& missing : absent) {
    SCOPED_TRACE(std::to_string(missing.first) + ":" +
                 std::to_string(missing.second));
    BlobIndex index;
    make_index(missing.first, missing.second, payloads[0], &index);
    std::unique_ptr<BlobContents> value;
    const Status status = GetFromRelocationFile(
        *reader, ReadOptions(), index, /*range_offset=*/0, kWholeBlobLength,
        /*allocator=*/nullptr, &value, /*bytes_read=*/nullptr);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_NE(status.ToString().find("entry is missing"), std::string::npos)
        << status.ToString();
  }
  // One location entry per group: 3 + 1 + 1.
  std::unique_ptr<RandomAccessFileReader> file_reader;
  ASSERT_OK(RandomAccessFileReader::Create(
      immutable_options.fs,
      BlobFileName(immutable_options.cf_paths.front().path,
                   relocation_file_number),
      FileOptions(), &file_reader, /*dbg=*/nullptr));
  std::unique_ptr<TableProperties> properties;
  ASSERT_OK(ReadTableProperties(file_reader.get(), file_size,
                                kBlockBasedTableMagicNumber, immutable_options,
                                ReadOptions(), &properties));
  EXPECT_EQ(properties->num_entries, 5U);
}

TEST_F(BlobFileReaderTest, RelocationLocationEntryNeedsValueTypeAndSequence0) {
  // A location entry key must have type kTypeValue and sequence 0. A file
  // whose entry has type kTypeBlobIndex, or sequence 5, fails the lookup with
  // Corruption. Both lookup paths are checked: the raw lookup of a value read
  // and the table iterator of a stored-copy read (StreamStoredBlob()). The
  // iterator must not resolve a kTypeBlobIndex entry as an embedded blob
  // before the relocation reader checks its type.
  for (const auto& footer : {PackSequenceAndType(0, kTypeBlobIndex),
                             PackSequenceAndType(5, kTypeValue)}) {
    SCOPED_TRACE(footer);
    Options options;
    options.env = mock_env_.get();
    options.cf_paths.emplace_back(
        test::PerThreadDBPath(
            mock_env_.get(), "RelocationEntryKeyType" + std::to_string(footer)),
        0);
    options.enable_blob_files = true;
    BlockBasedTableOptions table_options;
    table_options.format_version = 7;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    const ImmutableOptions immutable_options(options);
    const MutableCFOptions mutable_cf_options(options);
    const std::string payload = "value";
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTableBuilder::FinishBlobRelocationGroup:InternalKey",
        [footer](void* arg) {
          EncodeFixed64(static_cast<char*>(arg) + kBlobRelocationKeySize,
                        footer);
        });
    SyncPoint::GetInstance()->EnableProcessing();
    BlobRelocationFileMetadata metadata;
    uint64_t file_size = 0;
    WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                        /*column_family_id=*/1, /*blob_file_number=*/400,
                        {{100, 10, payload, kNoCompression}}, &metadata,
                        &file_size);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    std::unique_ptr<BlobFileReader> reader;
    ASSERT_OK(OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), /*column_family_id=*/1,
        RelocationPhysicalFile(400, file_size, metadata),
        /*db_session_id=*/"reader", table_options,
        mutable_cf_options.compression_manager.get(), &reader));
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(&encoded, 100,
                                  {.origin_file_number = 100,
                                   .original_value_offset = 10,
                                   .stored_value_size = payload.size(),
                                   .compression = kNoCompression});
    BlobIndex index;
    ASSERT_OK(index.DecodeFrom(encoded));
    std::unique_ptr<BlobContents> value;
    const Status status = GetFromRelocationFile(
        *reader, ReadOptions(), index, /*range_offset=*/0, kWholeBlobLength,
        /*allocator=*/nullptr, &value, /*bytes_read=*/nullptr);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_NE(status.ToString().find("Invalid blob relocation entry key"),
              std::string::npos)
        << status.ToString();

    uint32_t record_checksum = 0;
    const Status stream_status = reader->relocation()->StreamStoredBlob(
        ReadOptions(), index, [](const Slice&) { return Status::OK(); },
        &record_checksum);
    ASSERT_TRUE(stream_status.IsCorruption()) << stream_status.ToString();
    EXPECT_NE(
        stream_status.ToString().find("Invalid blob relocation entry key"),
        std::string::npos)
        << stream_status.ToString();
  }
}

TEST_F(BlobFileReaderTest, CompressedRelocationLocationBlocksReadBack) {
  // Location blocks use the column family's compression. Round 0 reads some
  // values one at a time, and round 1 reads all values in one MultiGetBlob
  // batch. Each round uses a new block cache, so the first read of each block
  // in a round misses the cache and reads the compressed block from the file.
  CompressionType compression = kNoCompression;
  for (CompressionType candidate :
       {kLZ4Compression, kZSTD, kSnappyCompression}) {
    if (CompressionTypeSupported(candidate)) {
      compression = candidate;
      break;
    }
  }
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("No supported compression type");
    return;
  }
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "CompressedRelocationBlocks"), 0);
  options.enable_blob_files = true;
  options.compression = compression;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.block_cache = NewLRUCache(8 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint64_t kOrigin = 100;
  constexpr int kRecords = 5000;
  std::vector<std::string> payloads;
  payloads.reserve(kRecords);
  for (int i = 0; i < kRecords; ++i) {
    payloads.push_back("value-" + std::to_string(i));
  }
  std::vector<RelocationTestRecord> records;
  records.reserve(kRecords);
  for (int i = 0; i < kRecords; ++i) {
    records.push_back({kOrigin, static_cast<uint64_t>(10 + i * 100),
                       payloads[i], kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      /*column_family_id=*/1, /*blob_file_number=*/400, records,
                      &metadata, &file_size);
  std::unique_ptr<RandomAccessFileReader> file_reader;
  ASSERT_OK(RandomAccessFileReader::Create(
      immutable_options.fs,
      BlobFileName(immutable_options.cf_paths.front().path, 400), FileOptions(),
      &file_reader, /*dbg=*/nullptr));
  std::unique_ptr<TableProperties> properties;
  ASSERT_OK(ReadTableProperties(file_reader.get(), file_size,
                                kBlockBasedTableMagicNumber, immutable_options,
                                ReadOptions(), &properties));
  // format_version 7 writes the compression name as
  // "<compression manager>;<hex compression types used>;".
  char expected_name[32];
  snprintf(expected_name, sizeof(expected_name), "BuiltinV2;%02X;",
           static_cast<unsigned>(compression));
  EXPECT_EQ(properties->compression_name, expected_name);

  for (int round = 0; round < 2; ++round) {
    SCOPED_TRACE(round);
    // A new block cache each round, so the first read of each block misses the
    // cache.
    BlockBasedTableOptions reader_options = table_options;
    reader_options.block_cache = NewLRUCache(8 << 20);
    std::unique_ptr<BlobFileReader> reader;
    ASSERT_OK(OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), /*column_family_id=*/1,
        RelocationPhysicalFile(400, file_size, metadata),
        /*db_session_id=*/"reader", reader_options,
        mutable_cf_options.compression_manager.get(), &reader));
    std::vector<BlobIndex> indexes(kRecords);
    for (int i = 0; i < kRecords; ++i) {
      std::string encoded;
      BlobIndex::EncodeIndirectBlob(
          &encoded, kOrigin,
          {.origin_file_number = kOrigin,
           .original_value_offset = records[i].original_value_offset,
           .stored_value_size = payloads[i].size(),
           .compression = kNoCompression});
      ASSERT_OK(indexes[i].DecodeFrom(encoded));
    }
    if (round == 0) {
      for (int i = 0; i < kRecords; i += 97) {
        std::unique_ptr<BlobContents> value;
        ASSERT_OK(GetFromRelocationFile(*reader, ReadOptions(), indexes[i], 0,
                                        kWholeBlobLength, nullptr, &value,
                                        nullptr))
            << i;
        EXPECT_EQ(value->data(), payloads[i]);
      }
    } else {
      std::vector<SameFileBlobStandaloneRead> outputs(kRecords);
      std::vector<Status> statuses(kRecords);
      std::vector<RelocationBlobReadRequest> requests;
      requests.reserve(kRecords);
      for (int i = 0; i < kRecords; ++i) {
        requests.push_back(MakeRelocationRequest(
            &indexes[i], 0, kWholeBlobLength, &statuses[i], &outputs[i]));
      }
      reader->relocation()->MultiGetBlob(
          ReadOptions(), nullptr, requests.size(), requests.data(), nullptr);
      for (int i = 0; i < kRecords; ++i) {
        ASSERT_OK(statuses[i]) << i;
        EXPECT_EQ(outputs[i].contents->data(), payloads[i]);
      }
    }
  }
}

TEST_F(BlobFileReaderTest, RelocationTableOptionsUseStandardIndexOnly) {
  // Relocation files never carry a user-defined index, so a CF configured
  // with a custom index mode must still produce valid relocation options.
  for (const auto mode :
       {BlockBasedTableOptions::IndexMode::kCustomDefault,
        BlockBasedTableOptions::IndexMode::kCustomOnly,
        BlockBasedTableOptions::IndexMode::kStandardRequired}) {
    BlockBasedTableOptions source;
    source.index_mode = mode;
    source.use_udi_as_primary_index = true;
    const BlockBasedTableOptions relocation =
        MakeBlobRelocationTableOptions(source);
    ASSERT_EQ(relocation.GetEffectiveIndexMode(),
              BlockBasedTableOptions::IndexMode::kStandardOnly);
    ASSERT_EQ(relocation.user_defined_index_factory, nullptr);
    BlockBasedTableFactory factory(relocation);
    ASSERT_OK(factory.ValidateOptions(DBOptions(), ColumnFamilyOptions()));
  }
}

TEST_F(BlobFileReaderTest, RelocationTableOptionsForcePointLookupLayout) {
  // MakeBlobRelocationTableOptions forces the relocation table layout (no block
  // alignment, binary search data blocks with no hash index, no index key
  // shortening, 4 KB blocks, format_version >= 6), whatever the column family
  // sets.
  BlockBasedTableOptions source;
  source.block_align = true;
  source.super_block_alignment_size = 1 << 20;
  source.block_restart_interval = 1;
  source.data_block_index_type = BlockBasedTableOptions::kDataBlockBinarySearch;
  source.block_size = 64 * 1024;
  const BlockBasedTableOptions relocation =
      MakeBlobRelocationTableOptions(source);
  EXPECT_FALSE(relocation.block_align);
  EXPECT_EQ(relocation.super_block_alignment_size, 0U);
  // The CF restart interval is kept.
  EXPECT_EQ(relocation.block_restart_interval, 1);
  // Lookups land between location entry keys: no hash index, and the index
  // key of a block is its last key.
  EXPECT_EQ(relocation.data_block_index_type,
            BlockBasedTableOptions::kDataBlockBinarySearch);
  EXPECT_EQ(relocation.index_shortening,
            BlockBasedTableOptions::IndexShorteningMode::kNoShortening);
  EXPECT_EQ(relocation.block_size, 4U * 1024);
  EXPECT_GE(relocation.format_version, 6U);
}

TEST_F(BlobFileReaderTest, RelocationIndexPinningFollowsTableOptions) {
  // With cache_index_and_filter_blocks, the index block of a relocation file
  // lives in the block cache. By default it is not pinned, as for a non-L0
  // SST, so each read looks it up in the block cache. With
  // unpartitioned_pinning = kAll it is pinned, so reads do not look it up.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationIndexPinning"),
      0);
  options.enable_blob_files = true;
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.checksum = kCRC32c;
  table_options.cache_index_and_filter_blocks = true;
  table_options.block_cache = NewLRUCache(8 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 400;
  constexpr uint64_t origin = 100;
  const std::string payload = "pinned-index-value";
  const std::vector<RelocationTestRecord> records{
      {origin, /*original_value_offset=*/10, payload, kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  std::string encoded;
  BlobIndex::EncodeIndirectBlob(&encoded, origin,
                                {.origin_file_number = origin,
                                 .original_value_offset = 10,
                                 .stored_value_size = payload.size(),
                                 .compression = kNoCompression});
  BlobIndex index;
  ASSERT_OK(index.DecodeFrom(encoded));
  Statistics* const stats = options.statistics.get();
  for (const bool pin_all : {false, true}) {
    SCOPED_TRACE(pin_all);
    BlockBasedTableOptions reader_options = table_options;
    reader_options.block_cache = NewLRUCache(8 << 20);
    if (pin_all) {
      reader_options.metadata_cache_options.unpartitioned_pinning =
          PinningTier::kAll;
    }
    std::unique_ptr<BlobFileReader> reader;
    ASSERT_OK(OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), column_family_id,
        RelocationPhysicalFile(relocation_file_number, file_size, metadata),
        /*db_session_id=*/"reader", reader_options,
        mutable_cf_options.compression_manager.get(), &reader));
    std::unique_ptr<BlobContents> value;
    // The first read warms the data block.
    ASSERT_OK(GetFromRelocationFile(*reader, ReadOptions(), index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr));
    const uint64_t index_lookups =
        stats->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
        stats->getTickerCount(BLOCK_CACHE_INDEX_MISS);
    value.reset();
    ASSERT_OK(GetFromRelocationFile(*reader, ReadOptions(), index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr));
    ASSERT_EQ(value->data(), payload);
    const uint64_t delta = stats->getTickerCount(BLOCK_CACHE_INDEX_HIT) +
                           stats->getTickerCount(BLOCK_CACHE_INDEX_MISS) -
                           index_lookups;
    EXPECT_EQ(delta, pin_all ? 0U : 1U);
  }
}

TEST_F(BlobFileReaderTest, RelocationMultiGetReadsColdDataBlocksInOneBatch) {
  // Relocation MultiGet looks up all keys of a batch first. It reads the data
  // blocks that are not in the block cache with one batched read. Blocks that
  // are already in the block cache need no read. Keys in the same block, and
  // duplicate keys, share one block read.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationMultiGetColdBlocks"),
      0);
  options.enable_blob_files = true;
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.checksum = kCRC32c;
  table_options.block_cache = NewLRUCache(8 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 400;
  constexpr uint64_t origin = 100;
  // A location entry holds 32 small values (about 85 bytes with its key, an
  // estimate), so 40000 values (1250 entries) fill about 25 data blocks of
  // 4 KB.
  constexpr int kRecords = 40000;
  std::vector<std::string> payloads;
  std::vector<RelocationTestRecord> records;
  payloads.reserve(kRecords);
  for (int i = 0; i < kRecords; ++i) {
    payloads.push_back("value-" + std::to_string(1000000 + i));
  }
  for (int i = 0; i < kRecords; ++i) {
    records.push_back({origin, static_cast<uint64_t>(10 + i * 100), payloads[i],
                       kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  const auto open_reader = [&](const BlockBasedTableOptions& reader_options,
                               std::unique_ptr<BlobFileReader>* reader) {
    ASSERT_OK(OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), column_family_id,
        RelocationPhysicalFile(relocation_file_number, file_size, metadata),
        /*db_session_id=*/"reader", reader_options,
        mutable_cf_options.compression_manager.get(), reader));
  };
  std::unique_ptr<BlobFileReader> reader;
  open_reader(table_options, &reader);

  // 30 keys spread over the file, two keys next to each other (one block)
  // and one duplicate.
  std::vector<int> picks;
  for (int i = 0; i < 30; ++i) {
    picks.push_back(i * 1333);
  }
  picks.push_back(1);
  picks.push_back(1333);
  std::vector<BlobIndex> indexes(picks.size());
  for (size_t i = 0; i < picks.size(); ++i) {
    const std::string& payload = payloads[picks[i]];
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, origin,
        {.origin_file_number = origin,
         .original_value_offset = records[picks[i]].original_value_offset,
         .stored_value_size = payload.size(),
         .compression = kNoCompression});
    ASSERT_OK(indexes[i].DecodeFrom(encoded));
  }
  std::vector<SameFileBlobStandaloneRead> outputs(picks.size());
  std::vector<Status> statuses(picks.size());
  std::vector<RelocationBlobReadRequest> requests(picks.size());
  const auto reset_requests = [&]() {
    for (size_t i = 0; i < picks.size(); ++i) {
      outputs[i].contents.reset();
      statuses[i] = Status::OK();
      requests[i] = MakeRelocationRequest(&indexes[i], 0, kWholeBlobLength,
                                          &statuses[i], &outputs[i]);
    }
  };
  size_t batched_reads = 0;
  size_t blocks_read = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::MultiGetRawEntries:RetrieveMultipleBlocks",
      [&](void* arg) {
        ++batched_reads;
        for (const BlockHandle& handle :
             *static_cast<
                 autovector<BlockHandle, MultiGetContext::MAX_BATCH_SIZE>*>(
                 arg)) {
          blocks_read += handle.IsNull() ? 0 : 1;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ReadOptions read_options;
  read_options.verify_checksums = true;
  reset_requests();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     requests.size(), requests.data(),
                                     /*bytes_read=*/nullptr);
  for (size_t i = 0; i < picks.size(); ++i) {
    ASSERT_OK(statuses[i]) << i;
    EXPECT_EQ(outputs[i].contents->data(), payloads[picks[i]]) << i;
  }
  // Cold: one batched read of many distinct blocks (the duplicate and the
  // neighbor need no extra block).
  EXPECT_EQ(batched_reads, 1U);
  EXPECT_GT(blocks_read, 10U);
  EXPECT_LT(blocks_read, picks.size() - 1);

  // Warm: the blocks are in the block cache, so no block read.
  batched_reads = 0;
  reset_requests();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     requests.size(), requests.data(),
                                     /*bytes_read=*/nullptr);
  for (size_t i = 0; i < picks.size(); ++i) {
    ASSERT_OK(statuses[i]) << i;
  }
  EXPECT_EQ(batched_reads, 0U);

  // An offset inside the directory range of its origin but not in the table:
  // the location entry found does not hold it.
  {
    const std::string& payload = payloads[picks[3]];
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, origin,
        {.origin_file_number = origin,
         .original_value_offset = records[picks[3]].original_value_offset + 1,
         .stored_value_size = payload.size(),
         .compression = kNoCompression});
    BlobIndex absent;
    ASSERT_OK(absent.DecodeFrom(encoded));
    SameFileBlobStandaloneRead absent_output;
    Status absent_status;
    RelocationBlobReadRequest absent_request = MakeRelocationRequest(
        &absent, 0, kWholeBlobLength, &absent_status, &absent_output);
    reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                       /*num_reads=*/1, &absent_request,
                                       /*bytes_read=*/nullptr);
    EXPECT_TRUE(absent_status.IsCorruption()) << absent_status.ToString();
    EXPECT_NE(absent_status.ToString().find("entry is missing"),
              std::string::npos)
        << absent_status.ToString();
    EXPECT_EQ(absent_output.contents, nullptr);
  }

  // A reader with a cold block cache and kBlockCacheTier: Incomplete.
  BlockBasedTableOptions cold_options = table_options;
  cold_options.block_cache = NewLRUCache(8 << 20);
  std::unique_ptr<BlobFileReader> cold_reader;
  open_reader(cold_options, &cold_reader);
  ReadOptions no_io = read_options;
  no_io.read_tier = kBlockCacheTier;
  reset_requests();
  cold_reader->relocation()->MultiGetBlob(no_io, /*allocator=*/nullptr,
                                          requests.size(), requests.data(),
                                          /*bytes_read=*/nullptr);
  for (size_t i = 0; i < picks.size(); ++i) {
    EXPECT_TRUE(statuses[i].IsIncomplete()) << i << statuses[i].ToString();
  }

  // A single relocated Get with a cold cache does one data block read on the
  // normal block path and one plain positional record read, and no batched
  // block read. The block cache counts exactly one miss, so the read path
  // does not look the block up a second time.
  {
    BlockBasedTableOptions single_options = table_options;
    single_options.block_cache = NewLRUCache(8 << 20);
    std::unique_ptr<BlobFileReader> single_reader;
    open_reader(single_options, &single_reader);
    size_t single_reads = 0;
    size_t multi_reads = 0;
    SyncPoint::GetInstance()->SetCallBack("MultiReadGen2:SingleRead",
                                          [&](void*) { ++single_reads; });
    SyncPoint::GetInstance()->SetCallBack("MultiReadGen2:Requests",
                                          [&](void*) { ++multi_reads; });
    batched_reads = 0;
    Statistics* const stats = options.statistics.get();
    const uint64_t misses = stats->getTickerCount(BLOCK_CACHE_MISS);
    const uint64_t data_misses = stats->getTickerCount(BLOCK_CACHE_DATA_MISS);
    // Block cache misses are counted per level in the perf context.
    SetPerfLevel(PerfLevel::kEnableCount);
    get_perf_context()->Reset();
    get_perf_context()->EnablePerLevelPerfContext();
    std::unique_ptr<BlobContents> value;
    ASSERT_OK(GetFromRelocationFile(*single_reader, read_options, indexes[3],
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr));
    uint64_t perf_misses = 0;
    for (const auto& level : *get_perf_context()->level_to_perf_context) {
      perf_misses += level.second.block_cache_miss_count;
    }
    get_perf_context()->ClearPerLevelPerfContext();
    get_perf_context()->DisablePerLevelPerfContext();
    SetPerfLevel(PerfLevel::kDisable);
    EXPECT_EQ(value->data(), payloads[picks[3]]);
    EXPECT_EQ(batched_reads, 0U);
    EXPECT_EQ(multi_reads, 1U);
    EXPECT_EQ(single_reads, 1U);
    EXPECT_EQ(stats->getTickerCount(BLOCK_CACHE_MISS), misses + 1);
    EXPECT_EQ(stats->getTickerCount(BLOCK_CACHE_DATA_MISS), data_misses + 1);
    EXPECT_EQ(perf_misses, 1U);
    SyncPoint::GetInstance()->ClearCallBack("MultiReadGen2:SingleRead");
    SyncPoint::GetInstance()->ClearCallBack("MultiReadGen2:Requests");
  }

  // A corrupt data block fails only the keys in that block.
  size_t verified_blocks = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "RetrieveMultipleBlocks:VerifyChecksum", [&](void* arg) {
        if (verified_blocks++ == 1) {
          *static_cast<Status*>(arg) = Status::Corruption("injected");
        }
      });
  reset_requests();
  cold_reader->relocation()->MultiGetBlob(read_options,
                                          /*allocator=*/nullptr,
                                          requests.size(), requests.data(),
                                          /*bytes_read=*/nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  size_t failed = 0;
  for (size_t i = 0; i < picks.size(); ++i) {
    if (statuses[i].ok()) {
      EXPECT_EQ(outputs[i].contents->data(), payloads[picks[i]]) << i;
    } else {
      EXPECT_TRUE(statuses[i].IsCorruption()) << i;
      ++failed;
    }
  }
  EXPECT_GE(failed, 1U);
  EXPECT_LT(failed, 4U);

  // A damaged record fails its checksum on the single-read path (one Get)
  // and on the batched path (two records), and only for that record.
  const std::string file_path = BlobFileName(
      immutable_options.cf_paths.front().path, relocation_file_number);
  std::string file_contents;
  ASSERT_OK(
      ReadFileToString(immutable_options.fs.get(), file_path, &file_contents));
  const size_t payload_pos = file_contents.find(payloads[picks[3]]);
  ASSERT_NE(payload_pos, std::string::npos);
  file_contents[payload_pos + 2] ^= 0x1;
  ASSERT_OK(
      WriteStringToFile(immutable_options.fs.get(), file_contents, file_path));
  BlockBasedTableOptions damaged_options = table_options;
  damaged_options.block_cache = NewLRUCache(8 << 20);
  std::unique_ptr<BlobFileReader> damaged_reader;
  open_reader(damaged_options, &damaged_reader);
  std::unique_ptr<BlobContents> damaged_value;
  EXPECT_TRUE(GetFromRelocationFile(*damaged_reader, read_options, indexes[3],
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &damaged_value,
                                    /*bytes_read=*/nullptr)
                  .IsCorruption());
  std::array<SameFileBlobStandaloneRead, 2> pair_outputs;
  std::array<Status, 2> pair_statuses;
  std::array<RelocationBlobReadRequest, 2> pair_requests{
      MakeRelocationRequest(&indexes[3], 0, kWholeBlobLength, &pair_statuses[0],
                            &pair_outputs[0]),
      MakeRelocationRequest(&indexes[4], 0, kWholeBlobLength, &pair_statuses[1],
                            &pair_outputs[1])};
  damaged_reader->relocation()->MultiGetBlob(
      read_options, /*allocator=*/nullptr, pair_requests.size(),
      pair_requests.data(), /*bytes_read=*/nullptr);
  EXPECT_TRUE(pair_statuses[0].IsCorruption()) << pair_statuses[0].ToString();
  ASSERT_OK(pair_statuses[1]);
  EXPECT_EQ(pair_outputs[1].contents->data(), payloads[picks[4]]);

  // Callers send the internal range functions only strict parts of a value (see
  // ReadPathBlobResolver::ResolveColumnRange), and these functions do not turn
  // a range into a whole read. So a range read checks no checksum, even when
  // the test passes a range that covers the whole uncompressed value. On the
  // damaged record, a range of the whole value and a strict sub-range both
  // return OK, for one request and for a batch (both use
  // BlockBasedTable::MultiGetSameFileBlob()). A range read counts only the
  // range bytes in `bytes_read`.
  const size_t damaged_size = payloads[picks[3]].size();
  ASSERT_OK(GetFromRelocationFile(*damaged_reader, read_options, indexes[3],
                                  /*range_offset=*/0, damaged_size,
                                  /*allocator=*/nullptr, &damaged_value,
                                  /*bytes_read=*/nullptr));
  EXPECT_NE(damaged_value->data(), payloads[picks[3]]);
  uint64_t range_bytes_read = 0;
  ASSERT_OK(GetFromRelocationFile(*damaged_reader, read_options, indexes[3],
                                  /*range_offset=*/0, damaged_size - 1,
                                  /*allocator=*/nullptr, &damaged_value,
                                  &range_bytes_read));
  EXPECT_EQ(range_bytes_read, damaged_size - 1);
  std::unique_ptr<BlobContents> whole_range_value;
  uint64_t whole_range_bytes_read = 0;
  ASSERT_OK(GetFromRelocationFile(*damaged_reader, read_options, indexes[4],
                                  /*range_offset=*/0, payloads[picks[4]].size(),
                                  /*allocator=*/nullptr, &whole_range_value,
                                  &whole_range_bytes_read));
  EXPECT_EQ(whole_range_value->data(), payloads[picks[4]]);
  EXPECT_EQ(whole_range_bytes_read, payloads[picks[4]].size());
  std::array<SameFileBlobStandaloneRead, 3> range_outputs;
  std::array<Status, 3> range_statuses;
  std::array<RelocationBlobReadRequest, 3> range_requests{
      MakeRelocationRequest(&indexes[3], 0, damaged_size, &range_statuses[0],
                            &range_outputs[0]),
      MakeRelocationRequest(&indexes[4], 0, payloads[picks[4]].size(),
                            &range_statuses[1], &range_outputs[1]),
      MakeRelocationRequest(&indexes[3], 0, damaged_size - 1,
                            &range_statuses[2], &range_outputs[2])};
  damaged_reader->relocation()->MultiGetBlob(
      read_options, /*allocator=*/nullptr, range_requests.size(),
      range_requests.data(), /*bytes_read=*/nullptr);
  ASSERT_OK(range_statuses[0]);
  EXPECT_NE(range_outputs[0].contents->data(), payloads[picks[3]]);
  ASSERT_OK(range_statuses[1]);
  EXPECT_EQ(range_outputs[1].contents->data(), payloads[picks[4]]);
  ASSERT_OK(range_statuses[2]);
  EXPECT_EQ(range_outputs[2].contents->size(), damaged_size - 1);
}

enum class RawLookupMode {
  kMmap,
  kDirect,
  kNoBlockCache,
  kNoFillCache,
  kBlockCacheTier
};

class RelocationRawLookupTest
    : public testing::TestWithParam<std::tuple<RawLookupMode, bool>> {};

TEST_P(RelocationRawLookupTest, ReadsCorrectValues) {
  // Relocation MultiGet in each I/O and cache mode, with more keys than one
  // lookup batch (MultiGetContext::MAX_BATCH_SIZE) and a duplicate key, or
  // with a single key (the single block read path).
  const RawLookupMode mode = std::get<0>(GetParam());
  const bool single = std::get<1>(GetParam());
  Env* const env = Env::Default();
  Options options;
  options.env = env;
  const std::string path = test::PerThreadDBPath(
      env, "RelocationRawLookup" + std::to_string(static_cast<int>(mode)) +
               (single ? "s" : "b"));
  ASSERT_OK(DestroyDir(env, path));
  ASSERT_OK(env->CreateDirIfMissing(path));
  options.cf_paths.emplace_back(path, 0);
  options.enable_blob_files = true;
  // Uncompressed location blocks: an mmap read then uses the mapping and never
  // fills the block cache, which the batched-read counts below expect.
  options.compression = kNoCompression;
  options.allow_mmap_reads = mode == RawLookupMode::kMmap;
  options.use_direct_reads = mode == RawLookupMode::kDirect;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.checksum = kCRC32c;
  if (mode == RawLookupMode::kNoBlockCache) {
    table_options.no_block_cache = true;
  } else {
    table_options.block_cache = NewLRUCache(8 << 20);
  }
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 500;
  constexpr uint64_t origin = 100;
  // A location entry holds 32 small values (about 85 bytes with its key, an
  // estimate), so 40000 values (1250 entries) fill about 25 data blocks of
  // 4 KB.
  constexpr int kRecords = 40000;
  std::vector<std::string> payloads;
  std::vector<RelocationTestRecord> records;
  payloads.reserve(kRecords);
  for (int i = 0; i < kRecords; ++i) {
    payloads.push_back("value-" + std::to_string(1000000 + i));
  }
  for (int i = 0; i < kRecords; ++i) {
    records.push_back({origin, static_cast<uint64_t>(10 + i * 100), payloads[i],
                       kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  std::unique_ptr<BlobFileReader> reader;
  const Status open_status = OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(DBOptions(options)),
      column_family_id,
      RelocationPhysicalFile(relocation_file_number, file_size, metadata),
      /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader);
  if (mode == RawLookupMode::kDirect && !open_status.ok()) {
    ROCKSDB_GTEST_SKIP("Direct I/O is not supported here");
    return;
  }
  ASSERT_OK(open_status);

  std::vector<int> picks;
  if (single) {
    picks.push_back(997);
  } else {
    for (int i = 0; i < 40; ++i) {
      picks.push_back(i * 997);
    }
    picks.push_back(997);
  }
  std::vector<BlobIndex> indexes(picks.size());
  for (size_t i = 0; i < picks.size(); ++i) {
    const std::string& payload = payloads[picks[i]];
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, origin,
        {.origin_file_number = origin,
         .original_value_offset = records[picks[i]].original_value_offset,
         .stored_value_size = payload.size(),
         .compression = kNoCompression});
    ASSERT_OK(indexes[i].DecodeFrom(encoded));
  }
  ReadOptions read_options;
  read_options.verify_checksums = true;
  read_options.fill_cache = mode != RawLookupMode::kNoFillCache;
  if (mode == RawLookupMode::kBlockCacheTier) {
    read_options.read_tier = kBlockCacheTier;
  }
  size_t batched_reads = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::MultiGetRawEntries:RetrieveMultipleBlocks",
      [&](void*) { ++batched_reads; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int round = 0; round < 2; ++round) {
    SCOPED_TRACE(round);
    batched_reads = 0;
    std::vector<SameFileBlobStandaloneRead> outputs(picks.size());
    std::vector<Status> statuses(picks.size());
    std::vector<RelocationBlobReadRequest> requests(picks.size());
    for (size_t i = 0; i < picks.size(); ++i) {
      requests[i] = MakeRelocationRequest(&indexes[i], 0, kWholeBlobLength,
                                          &statuses[i], &outputs[i]);
    }
    SetPerfLevel(PerfLevel::kEnableCount);
    get_perf_context()->Reset();
    reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                       requests.size(), requests.data(),
                                       /*bytes_read=*/nullptr);
    const uint64_t block_reads = get_perf_context()->block_read_count;
    SetPerfLevel(PerfLevel::kDisable);
    if (mode == RawLookupMode::kBlockCacheTier) {
      // The block cache is cold and no I/O is allowed, also for one key.
      for (size_t i = 0; i < picks.size(); ++i) {
        EXPECT_TRUE(statuses[i].IsIncomplete()) << i << statuses[i].ToString();
      }
      EXPECT_EQ(batched_reads, 0U);
      EXPECT_EQ(block_reads, 0U);
      continue;
    }
    for (size_t i = 0; i < picks.size(); ++i) {
      ASSERT_OK(statuses[i]) << i;
      EXPECT_EQ(outputs[i].contents->data(), payloads[picks[i]]) << i;
    }
    // 41 keys are looked up in two batches. Blocks stay in the block cache
    // only with a block cache and fill_cache, and not with mmap reads (as in
    // the normal MultiGet path, mmap blocks are read from the mapping). A
    // single key never takes the batched read.
    const bool cached = mode == RawLookupMode::kDirect;
    if (single || (round > 0 && cached)) {
      EXPECT_EQ(batched_reads, 0U);
    } else {
      EXPECT_EQ(batched_reads, 2U);
    }
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(DestroyDir(env, path));
}

INSTANTIATE_TEST_CASE_P(
    BlobFileReaderTest, RelocationRawLookupTest,
    ::testing::Combine(::testing::Values(RawLookupMode::kMmap,
                                         RawLookupMode::kDirect,
                                         RawLookupMode::kNoBlockCache,
                                         RawLookupMode::kNoFillCache,
                                         RawLookupMode::kBlockCacheTier),
                       ::testing::Bool()));

// Writes one relocation file of 40000 small values of one origin for the
// pinned location block tests. A location entry holds 32 values (about 85
// bytes with its key, an estimate), so the file has about 25 data blocks of
// 4 KB, and lookups cross block boundaries.
struct PinnedBlocksTestFile {
  static constexpr uint32_t kColumnFamilyId = 1;
  static constexpr uint64_t kFileNumber = 600;
  static constexpr uint64_t kOrigin = 100;
  static constexpr int kRecords = 40000;

  // With `mmap`, the file is read through allow_mmap_reads and its blocks are
  // not compressed, so the data blocks point into the mapped file.
  PinnedBlocksTestFile(const std::string& name, std::shared_ptr<Cache> cache,
                       bool mmap = false) {
    Env* const env = Env::Default();
    options.env = env;
    path = test::PerThreadDBPath(env, name);
    EXPECT_OK(DestroyDir(env, path));
    EXPECT_OK(env->CreateDirIfMissing(path));
    options.cf_paths.emplace_back(path, 0);
    options.enable_blob_files = true;
    options.allow_mmap_reads = mmap;
    if (mmap) {
      options.compression = kNoCompression;
    }
    table_options.format_version = 7;
    table_options.checksum = kCRC32c;
    if (cache == nullptr) {
      table_options.no_block_cache = true;
    } else {
      table_options.block_cache = std::move(cache);
    }
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    immutable_options = std::make_unique<ImmutableOptions>(options);
    file_options = FileOptions(DBOptions(options));
    const MutableCFOptions mutable_cf_options(options);
    for (int i = 0; i < kRecords; ++i) {
      payloads.push_back("value-" + std::to_string(1000000 + i));
    }
    for (int i = 0; i < kRecords; ++i) {
      records.push_back({kOrigin, static_cast<uint64_t>(10 + i * 100),
                         payloads[i], kNoCompression});
    }
    WriteRelocationFile(*immutable_options, mutable_cf_options, table_options,
                        kColumnFamilyId, kFileNumber, records, &metadata,
                        &file_size);
  }

  Status Open(bool pin, std::unique_ptr<BlobFileReader>* reader,
              const ReadOptions& read_options = ReadOptions()) const {
    return OpenRelocationReader(
        *immutable_options, read_options, FileOptions(DBOptions(options)),
        kColumnFamilyId,
        RelocationPhysicalFile(kFileNumber, file_size, metadata),
        /*db_session_id=*/"reader", table_options,
        /*compression_manager=*/nullptr, reader, pin);
  }

  // Looks up every value, plus one offset after each value that the file does
  // not hold, in batches of 32. Returns one line per lookup: the status, and
  // the value when the lookup succeeded.
  std::vector<std::string> LookUpAll(const BlobFileReader& reader) const {
    std::vector<BlobIndex> indexes;
    for (int i = 0; i < kRecords; ++i) {
      for (uint64_t delta : {uint64_t{0}, uint64_t{1}}) {
        const std::string& payload = payloads[i];
        std::string encoded;
        BlobIndex::EncodeIndirectBlob(
            &encoded, kOrigin,
            {.origin_file_number = kOrigin,
             .original_value_offset = records[i].original_value_offset + delta,
             .stored_value_size = payload.size(),
             .compression = kNoCompression});
        indexes.emplace_back();
        EXPECT_OK(indexes.back().DecodeFrom(encoded));
      }
    }
    std::vector<std::string> results;
    constexpr size_t kBatch = MultiGetContext::MAX_BATCH_SIZE;
    for (size_t begin = 0; begin < indexes.size(); begin += kBatch) {
      const size_t count = std::min(kBatch, indexes.size() - begin);
      std::vector<Status> statuses(count);
      std::vector<SameFileBlobStandaloneRead> outputs(count);
      std::vector<RelocationBlobReadRequest> requests;
      for (size_t k = 0; k < count; ++k) {
        requests.push_back(MakeRelocationRequest(&indexes[begin + k], 0,
                                                 kWholeBlobLength, &statuses[k],
                                                 &outputs[k]));
      }
      reader.relocation()->MultiGetBlob(ReadOptions(), /*allocator=*/nullptr,
                                        count, requests.data(),
                                        /*bytes_read=*/nullptr);
      for (size_t k = 0; k < count; ++k) {
        results.push_back(statuses[k].ToString() + ":" +
                          (statuses[k].ok()
                               ? outputs[k].contents->data().ToString()
                               : std::string()));
      }
    }
    return results;
  }

  Options options;
  BlockBasedTableOptions table_options;
  std::unique_ptr<ImmutableOptions> immutable_options;
  FileOptions file_options;
  std::string path;
  std::vector<std::string> payloads;
  std::vector<RelocationTestRecord> records;
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
};

TEST(BlobRelocationPinnedBlocksTest, SameResultsAsNormalLookups) {
  // With and without a block cache, a reader that keeps its location blocks
  // returns the same values and errors as a normal reader, for every value of
  // a file with about 25 data blocks and for offsets the file does not hold.
  for (bool with_cache : {true, false}) {
    SCOPED_TRACE(with_cache);
    const PinnedBlocksTestFile file(
        with_cache ? "PinnedSameResultsCache" : "PinnedSameResultsNoCache",
        with_cache ? NewLRUCache(8 << 20) : nullptr);
    std::unique_ptr<BlobFileReader> normal;
    std::unique_ptr<BlobFileReader> pinned;
    ASSERT_OK(file.Open(/*pin=*/false, &normal));
    ASSERT_OK(file.Open(/*pin=*/true, &pinned));
    EXPECT_EQ(normal->relocation()->pinned_location_block_bytes(), 0U);
    EXPECT_GT(pinned->relocation()->pinned_location_block_bytes(), 0U);
    const std::vector<std::string> expected = file.LookUpAll(*normal);
    ASSERT_EQ(expected.size(), 2U * PinnedBlocksTestFile::kRecords);
    EXPECT_EQ(expected[0], "OK:" + file.payloads[0]);
    EXPECT_EQ(expected[1].rfind("Corruption", 0), 0U) << expected[1];
    EXPECT_EQ(file.LookUpAll(*pinned), expected);
  }
}

TEST(BlobRelocationPinnedBlocksTest, PinsWhenOpenReadDoesNotFillCache) {
  // The pin reads with its own options. An open whose ReadOptions has
  // fill_cache == false still keeps every location block in the block cache,
  // and later lookups read no data block. The cold open reads the blocks with
  // batched reads (up to MultiGetContext::MAX_BATCH_SIZE (32) blocks per
  // read).
  std::shared_ptr<Cache> cache = NewLRUCache(8 << 20);
  const PinnedBlocksTestFile file("PinnedNoFillCache", cache);
  ReadOptions open_options;
  open_options.fill_cache = false;
  std::atomic<int> batched_reads{0};
  SyncPoint::GetInstance()->SetCallBack(
      "BlockBasedTable::MultiGetRawEntries:RetrieveMultipleBlocks",
      [&](void*) { ++batched_reads; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<BlobFileReader> pinned;
  const Status open_status = file.Open(/*pin=*/true, &pinned, open_options);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(open_status);
  EXPECT_GT(batched_reads.load(), 0);
  ASSERT_GT(pinned->relocation()->pinned_location_block_bytes(), 0U);
  EXPECT_GT(cache->GetPinnedUsage(), 0U);
  SetPerfLevel(PerfLevel::kEnableCount);
  get_perf_context()->Reset();
  const std::vector<std::string> results = file.LookUpAll(*pinned);
  EXPECT_EQ(get_perf_context()->block_read_count, 0U);
  SetPerfLevel(PerfLevel::kDisable);
  EXPECT_EQ(results[0], "OK:" + file.payloads[0]);
}

TEST(BlobRelocationPinnedBlocksTest, KeepsMemoryMappedBlocks) {
  // With allow_mmap_reads and no compression, a data block points into the
  // mapped file, and the block cache does not take it. The reader still keeps
  // the blocks (their bytes are in the mapped file, not on the heap) and
  // returns the same results as a normal reader.
  std::shared_ptr<Cache> cache = NewLRUCache(8 << 20);
  const PinnedBlocksTestFile file("PinnedMmap", cache, /*mmap=*/true);
  std::unique_ptr<BlobFileReader> normal;
  std::unique_ptr<BlobFileReader> pinned;
  ASSERT_OK(file.Open(/*pin=*/false, &normal));
  ASSERT_OK(file.Open(/*pin=*/true, &pinned));
  ASSERT_GT(pinned->relocation()->pinned_location_block_bytes(), 0U);
  EXPECT_EQ(cache->GetPinnedUsage(), 0U);
  EXPECT_EQ(file.LookUpAll(*pinned), file.LookUpAll(*normal));
}

TEST(BlobRelocationPinnedBlocksTest, PinDoesNotBlockBlobFileEvict) {
  // A relocation file open holds a stripe mutex of the BlobFileCache while it
  // pins its location blocks. Relocation files use their own stripe mutexes,
  // so Evict() of a normal blob file never waits for that open. The test picks
  // a normal blob file number that would share the stripe of the relocation
  // file if both kinds used one set of 128 stripes, and evicts it while the
  // open waits inside the pin.
  std::shared_ptr<Cache> cache = NewLRUCache(8 << 20);
  const PinnedBlocksTestFile file("PinnedStripes", cache);
  // The readers get their own cache. A reader holds the table options, which
  // hold the block cache, so a reader in the block cache would keep that cache
  // alive forever.
  std::shared_ptr<Cache> file_cache = NewLRUCache(1024);
  BlobFileCache blob_file_cache(
      file_cache.get(), file.immutable_options.get(), &file.file_options,
      PinnedBlocksTestFile::kColumnFamilyId, /*blob_file_read_hist=*/nullptr,
      /*io_tracer=*/nullptr, /*db_session_id=*/"session",
      /*block_cache_tracer=*/nullptr);
  // The same Striped type, size and hash as one shared set of 128 stripes.
  Striped<CacheAlignedWrapper<port::Mutex>> single_set(128);
  uint64_t relocation_number = PinnedBlocksTestFile::kFileNumber;
  port::Mutex* const relocation_stripe =
      &single_set.Get(GetSliceForKey(&relocation_number));
  uint64_t blob_file_number = relocation_number + 1;
  while (&single_set.Get(GetSliceForKey(&blob_file_number)) !=
         relocation_stripe) {
    ++blob_file_number;
  }

  std::promise<void> pin_started;
  std::promise<void> evict_done;
  std::shared_future<void> evict_done_future = evict_done.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "BlobRelocationFileReader::Open:PinLocationBlocks", [&](void*) {
        pin_started.set_value();
        evict_done_future.wait();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  MutableCFOptions mutable_cf_options(file.options);
  mutable_cf_options.pin_blob_relocation_location_blocks = true;
  Status open_status;
  std::thread opener([&]() {
    CacheHandleGuard<BlobFileReader> reader;
    open_status = blob_file_cache.GetRelocationFileReader(
        ReadOptions(),
        RelocationPhysicalFile(PinnedBlocksTestFile::kFileNumber,
                               file.file_size, file.metadata),
        mutable_cf_options, &reader);
  });
  pin_started.get_future().wait();
  // With one shared set of stripes, this would wait for the open forever.
  blob_file_cache.Evict(blob_file_number);
  evict_done.set_value();
  opener.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(open_status);
}

TEST(BlobRelocationPinnedBlocksTest, OpenUsesCurrentTableOptions) {
  // SetOptions() can give the column family a new table factory. A relocation
  // file opened after that change uses the new table options. Here the new
  // options keep the index in a new block cache
  // (cache_index_and_filter_blocks), so the second open charges that cache.
  const PinnedBlocksTestFile file("RelocationTableOptionsChange",
                                  /*cache=*/nullptr);
  // The readers get their own cache, as in PinDoesNotBlockBlobFileEvict.
  std::shared_ptr<Cache> file_cache = NewLRUCache(1024);
  BlobFileCache blob_file_cache(
      file_cache.get(), file.immutable_options.get(), &file.file_options,
      PinnedBlocksTestFile::kColumnFamilyId, /*blob_file_read_hist=*/nullptr,
      /*io_tracer=*/nullptr, /*db_session_id=*/"session",
      /*block_cache_tracer=*/nullptr);
  const BlobPhysicalFile physical_file = RelocationPhysicalFile(
      PinnedBlocksTestFile::kFileNumber, file.file_size, file.metadata);
  MutableCFOptions mutable_cf_options(file.options);
  {
    CacheHandleGuard<BlobFileReader> reader;
    ASSERT_OK(blob_file_cache.GetRelocationFileReader(
        ReadOptions(), physical_file, mutable_cf_options, &reader));
  }
  // Closes the first reader, so the next read opens the file again.
  TableCache::Evict(file_cache.get(), PinnedBlocksTestFile::kFileNumber);

  std::shared_ptr<Cache> block_cache = NewLRUCache(8 << 20);
  BlockBasedTableOptions new_table_options = file.table_options;
  new_table_options.no_block_cache = false;
  new_table_options.block_cache = block_cache;
  new_table_options.cache_index_and_filter_blocks = true;
  mutable_cf_options.table_factory.reset(
      NewBlockBasedTableFactory(new_table_options));
  CacheHandleGuard<BlobFileReader> reader;
  ASSERT_OK(blob_file_cache.GetRelocationFileReader(
      ReadOptions(), physical_file, mutable_cf_options, &reader));
  EXPECT_GT(block_cache->GetUsage(), 0U);
}

TEST(BlobRelocationPinnedBlocksTest, KeptBlocksSurviveCachePressure) {
  // The kept blocks are charged to the block cache and are not evicted. After
  // other entries fill the cache (and evict each other), a lookup reads no
  // data block.
  std::shared_ptr<Cache> cache = NewLRUCache(1 << 20, /*num_shard_bits=*/0);
  const PinnedBlocksTestFile file("PinnedCachePressure", cache);
  std::unique_ptr<BlobFileReader> pinned;
  ASSERT_OK(file.Open(/*pin=*/true, &pinned));
  ASSERT_GT(pinned->relocation()->pinned_location_block_bytes(), 0U);
  EXPECT_GT(cache->GetPinnedUsage(), 0U);
  // 64 entries of 32 KB (2 MB) do not fit in the 1 MB cache.
  static const Cache::CacheItemHelper kFillerHelper{
      CacheEntryRole::kMisc, [](Cache::ObjectPtr, MemoryAllocator*) {}};
  static char filler_object;
  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(cache->Insert("filler" + std::to_string(i), &filler_object,
                            &kFillerHelper, 32 << 10));
  }
  Cache::Handle* const first_filler = cache->Lookup("filler0");
  EXPECT_EQ(first_filler, nullptr);
  if (first_filler != nullptr) {
    cache->Release(first_filler);
  }
  SetPerfLevel(PerfLevel::kEnableCount);
  get_perf_context()->Reset();
  const std::vector<std::string> results = file.LookUpAll(*pinned);
  EXPECT_EQ(get_perf_context()->block_read_count, 0U);
  SetPerfLevel(PerfLevel::kDisable);
  EXPECT_EQ(results[0], "OK:" + file.payloads[0]);
}

TEST(BlobRelocationPinnedBlocksTest, FallsBackWhenCacheCannotCharge) {
  // A block cache with strict_capacity_limit that is too small to hold the
  // blocks: Open still succeeds, keeps nothing, and lookups work normally.
  LRUCacheOptions cache_options;
  cache_options.capacity = 16 << 10;
  cache_options.num_shard_bits = 0;
  cache_options.strict_capacity_limit = true;
  const PinnedBlocksTestFile file("PinnedStrictCapacity",
                                  NewLRUCache(cache_options));
  std::unique_ptr<BlobFileReader> pinned;
  ASSERT_OK(file.Open(/*pin=*/true, &pinned));
  EXPECT_EQ(pinned->relocation()->pinned_location_block_bytes(), 0U);
  const std::vector<std::string> results = file.LookUpAll(*pinned);
  EXPECT_EQ(results[0], "OK:" + file.payloads[0]);
  EXPECT_EQ(results[2 * (PinnedBlocksTestFile::kRecords - 1)],
            "OK:" + file.payloads.back());
}

TEST(BlobRelocationPinnedBlocksTest, FallsBackOnPinReadError) {
  // A read error while Open() keeps the location blocks: Open() still
  // succeeds, keeps nothing, and lookups return the right values. Open() also
  // marks the error with IGNORE_STATUS_IF_ERROR, so db_stress does not expect
  // a read that hit this error to fail. The test injects read errors through
  // FaultInjectionTestFS only during the pin, as db_stress does with
  // read_fault_one_in.
  PinnedBlocksTestFile file("PinnedReadError", NewLRUCache(8 << 20));
  const std::shared_ptr<FaultInjectionTestFS> fault_fs =
      std::make_shared<FaultInjectionTestFS>(file.options.env->GetFileSystem());
  const std::unique_ptr<Env> fault_env = NewCompositeEnv(fault_fs);
  file.options.env = fault_env.get();
  file.immutable_options = std::make_unique<ImmutableOptions>(file.options);

  // Open() can also mark errors before the pin (for example, a short tail
  // prefetch read at the end of the file), so only the marks after the pin
  // starts are counted.
  bool pin_started = false;
  int ignored_errors = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "BlobRelocationFileReader::Open:PinLocationBlocks", [&](void*) {
        pin_started = true;
        fault_fs->SetThreadLocalErrorContext(
            FaultInjectionIOType::kRead, /*seed=*/0, /*one_in=*/1,
            /*retryable=*/false, /*has_data_loss=*/false);
        fault_fs->EnableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
      });
  SyncPoint::GetInstance()->SetCallBack("FaultInjectionIgnoreError",
                                        [&](void*) {
                                          if (pin_started) {
                                            ++ignored_errors;
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<BlobFileReader> pinned;
  const Status open_status = file.Open(/*pin=*/true, &pinned);
  fault_fs->DisableThreadLocalErrorInjection(FaultInjectionIOType::kRead);
  const int injected_errors =
      fault_fs->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kRead);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  ASSERT_OK(open_status);
  EXPECT_GT(injected_errors, 0);
  EXPECT_GT(ignored_errors, 0);
  EXPECT_EQ(pinned->relocation()->pinned_location_block_bytes(), 0U);
  const std::vector<std::string> results = file.LookUpAll(*pinned);
  EXPECT_EQ(results[0], "OK:" + file.payloads[0]);
  EXPECT_EQ(results[2 * (PinnedBlocksTestFile::kRecords - 1)],
            "OK:" + file.payloads.back());
}

TEST(BlobRelocationPinnedBlocksTest, CloseReleasesKeptBlocks) {
  // Closing the reader releases every cache handle it held, so the pinned
  // usage of the block cache returns to where it was before the open.
  std::shared_ptr<Cache> cache = NewLRUCache(8 << 20);
  const PinnedBlocksTestFile file("PinnedCloseReleases", cache);
  const size_t pinned_before = cache->GetPinnedUsage();
  std::unique_ptr<BlobFileReader> pinned;
  ASSERT_OK(file.Open(/*pin=*/true, &pinned));
  ASSERT_GT(pinned->relocation()->pinned_location_block_bytes(), 0U);
  EXPECT_GT(cache->GetPinnedUsage(), pinned_before);
  pinned.reset();
  EXPECT_EQ(cache->GetPinnedUsage(), pinned_before);
}

TEST_F(BlobFileReaderTest, RelocationStreamingWriteAndStreamedReadRoundTrip) {
  // Indirect blob GC writes a large value with the streaming
  // AddBlobRelocation() and reads one with StreamStoredBlob(). Example file
  // 300 holds three values of origins 100 and 200, written in two chunks each.
  // The writer puts the record checksum that the source returns into the
  // trailer, and the reader returns the checked trailer checksum.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationStreamingRoundTrip"),
      0);
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 300;
  const std::string first_value = "first-streamed-value";
  const std::string second_value(4096, 'y');
  const std::string third_value = "other-origin";
  const std::vector<RelocationTestRecord> records{
      {100, 10, first_value, kNoCompression},
      {100, 100, second_value, kNoCompression},
      {200, 7, third_value, kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size, /*streaming=*/true);
  const BlobPhysicalFile physical_file =
      RelocationPhysicalFile(relocation_file_number, file_size, metadata);
  const auto open_reader = [&](std::unique_ptr<BlobFileReader>* reader) {
    return OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), column_family_id,
        physical_file, /*db_session_id=*/"reader", table_options,
        mutable_cf_options.compression_manager.get(), reader);
  };
  const auto stream = [](const BlobFileReader& reader,
                         const RelocationTestRecord& record, std::string* value,
                         uint32_t* record_checksum = nullptr) {
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, record.origin_file_number,
        {.origin_file_number = record.origin_file_number,
         .original_value_offset = record.original_value_offset,
         .stored_value_size = record.stored_payload.size(),
         .compression = record.compression});
    BlobIndex blob_index;
    Status status = blob_index.DecodeFrom(Slice(encoded));
    if (!status.ok()) {
      return status;
    }
    value->clear();
    uint32_t checksum = 0;
    status = reader.relocation()->StreamStoredBlob(
        ReadOptions(), blob_index,
        [value](const Slice& chunk) {
          value->append(chunk.data(), chunk.size());
          return Status::OK();
        },
        &checksum);
    if (record_checksum != nullptr) {
      *record_checksum = checksum;
    }
    return status;
  };

  const std::string path = BlobFileName(immutable_options.cf_paths.front().path,
                                        relocation_file_number);
  std::string contents;
  ASSERT_OK(ReadFileToString(mock_env_.get(), path, &contents));
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(open_reader(&reader));
  for (const RelocationTestRecord& record : records) {
    SCOPED_TRACE(record.original_value_offset);
    std::string value;
    uint32_t record_checksum = 0;
    ASSERT_OK(stream(*reader, record, &value, &record_checksum));
    EXPECT_EQ(value, record.stored_payload);
    // The returned checksum is the one the source gave the writer, and it is
    // the 4-byte word after the compression byte in the trailer on disk.
    const uint32_t expected = BlobRelocationRecordChecksum(
        crc32c::Value(record.stored_payload.data(),
                      record.stored_payload.size()),
        record.compression, record.origin_file_number,
        record.original_value_offset);
    EXPECT_EQ(record_checksum, expected);
    const size_t position = contents.find(record.stored_payload.ToString());
    ASSERT_NE(position, std::string::npos);
    const size_t trailer = position + record.stored_payload.size();
    ASSERT_LE(trailer + kSimpleGen2BlobTrailerSize, contents.size());
    EXPECT_EQ(static_cast<CompressionType>(contents[trailer]),
              record.compression);
    EXPECT_EQ(DecodeFixed32(contents.data() + trailer + 1), expected);
  }

  // A request with origin 0 is a caller error, not a resource limit.
  Status origin_status;
  StoredRelocationFileReadRequest no_origin;
  no_origin.stored_value_size = 1;
  no_origin.status = &origin_status;
  CoalescedReadBuffers buffers;
  reader->relocation()->MultiGetStoredBlobs(
      ReadOptions(), /*coalesce_bytes=*/0, /*num_requests=*/1, &no_origin,
      /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
  ASSERT_TRUE(origin_status.IsInvalidArgument()) << origin_status.ToString();

  // Ranges out of order are a caller error too. Example: range 1 starts at
  // byte 4, inside range 0 (bytes 0 to 7).
  std::unique_ptr<RandomAccessFileReader> file_reader;
  ASSERT_OK(RandomAccessFileReader::Create(
      immutable_options.fs,
      BlobFileName(immutable_options.cf_paths.front().path,
                   relocation_file_number),
      FileOptions(), &file_reader, /*dbg=*/nullptr));
  const std::array<uint64_t, 2> offsets{0, 4};
  const std::array<size_t, 2> lengths{8, 2};
  std::array<Slice, 2> results;
  std::array<Status, 2> range_statuses;
  ReadCoalescedRanges(ReadOptions(), file_reader.get(), /*coalesce_bytes=*/0,
                      /*max_read_bytes=*/1 << 20, /*max_total_bytes=*/1 << 20,
                      offsets.size(), offsets.data(), lengths.data(),
                      results.data(), range_statuses.data(), &buffers,
                      /*num_reads=*/nullptr, /*read_bytes=*/nullptr);
  ASSERT_OK(range_statuses[0]);
  ASSERT_TRUE(range_statuses[1].IsInvalidArgument())
      << range_statuses[1].ToString();

  // Flip the compression byte in the trailer of the first value. The trailer
  // is one compression byte and a 4-byte checksum after the payload. The
  // stream reads the trailer first, so it fails before it delivers any byte.
  const size_t first_position = contents.find(first_value);
  ASSERT_NE(first_position, std::string::npos);
  const size_t first_trailer = first_position + first_value.size();
  contents[first_trailer] ^= 1;
  ASSERT_OK(WriteStringToFile(mock_env_.get(), contents, path));
  reader.reset();
  ASSERT_OK(open_reader(&reader));
  std::string value;
  Status corrupt = stream(*reader, records[0], &value);
  ASSERT_TRUE(corrupt.IsCorruption()) << corrupt.ToString();
  EXPECT_TRUE(value.empty());

  // Restore it and flip one byte of the record checksum instead. The stream
  // compares the checksum with the CRC of the streamed bytes, so the consumer
  // may get bytes, but the stream fails, and the caller must not publish
  // them. The other values still stream.
  contents[first_trailer] ^= 1;
  contents[first_trailer + 1] ^= 1;
  ASSERT_OK(WriteStringToFile(mock_env_.get(), contents, path));
  reader.reset();
  ASSERT_OK(open_reader(&reader));
  corrupt = stream(*reader, records[0], &value);
  ASSERT_TRUE(corrupt.IsCorruption()) << corrupt.ToString();
  ASSERT_OK(stream(*reader, records[1], &value));
  EXPECT_EQ(value, second_value);

  // Flip one payload byte of the third value. Its record checksum no longer
  // matches, so both stored reads of that value fail with Corruption.
  const size_t third_position = contents.find(third_value);
  ASSERT_NE(third_position, std::string::npos);
  contents[third_position + 1] ^= 1;
  ASSERT_OK(WriteStringToFile(mock_env_.get(), contents, path));
  reader.reset();
  ASSERT_OK(open_reader(&reader));
  const Status damaged = stream(*reader, records[2], &value);
  ASSERT_TRUE(damaged.IsCorruption()) << damaged.ToString();
  Status damaged_status;
  Slice damaged_payload;
  StoredRelocationFileReadRequest damaged_request;
  damaged_request.origin_file_number = records[2].origin_file_number;
  damaged_request.original_value_offset = records[2].original_value_offset;
  damaged_request.stored_value_size = third_value.size();
  damaged_request.compression = kNoCompression;
  damaged_request.stored_payload = &damaged_payload;
  damaged_request.status = &damaged_status;
  CoalescedReadBuffers damaged_buffers;
  reader->relocation()->MultiGetStoredBlobs(
      ReadOptions(), /*coalesce_bytes=*/0, /*num_requests=*/1, &damaged_request,
      /*max_stored_value_size=*/1 << 20, &damaged_buffers,
      /*bytes_read=*/nullptr);
  ASSERT_TRUE(damaged_status.IsCorruption()) << damaged_status.ToString();
  EXPECT_TRUE(damaged_payload.empty());
}

TEST_F(BlobFileReaderTest, RelocationRecordWithGivenChecksumRoundTrip) {
  // Indirect blob GC checks a value when it reads it, builds the new record
  // checksum with BlobRelocationRecordChecksum(), and gives it to
  // AddBlobRelocation(), which does not hash the payload again. Example file
  // 300 holds two values of origin 100. A record written with the right
  // checksum reads back. A record written with a wrong checksum fails the
  // read, which shows that the builder writes the given checksum.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationGivenChecksum"),
      0);
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 300;
  const std::string first_value = "given-checksum-value";
  const std::string second_value(2048, 'g');
  const std::vector<RelocationTestRecord> records{
      {100, 10, first_value, kNoCompression},
      {100, 100, second_value, kNoCompression}};
  std::vector<uint32_t> checksums;
  for (const RelocationTestRecord& record : records) {
    checksums.push_back(BlobRelocationRecordChecksum(
        crc32c::Value(record.stored_payload.data(),
                      record.stored_payload.size()),
        record.compression, record.origin_file_number,
        record.original_value_offset));
  }
  // The second record gets a wrong checksum.
  checksums[1] ^= 1;
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size, /*streaming=*/false, &checksums);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(), column_family_id,
      RelocationPhysicalFile(relocation_file_number, file_size, metadata),
      /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader));

  // The normal read path checks the record checksum too.
  for (size_t i = 0; i < records.size(); ++i) {
    SCOPED_TRACE(i);
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, records[i].origin_file_number,
        {.origin_file_number = records[i].origin_file_number,
         .original_value_offset = records[i].original_value_offset,
         .stored_value_size = records[i].stored_payload.size(),
         .compression = records[i].compression});
    BlobIndex index;
    ASSERT_OK(index.DecodeFrom(encoded));
    std::unique_ptr<BlobContents> value;
    const Status status = GetFromRelocationFile(
        *reader, ReadOptions(), index, /*range_offset=*/0, kWholeBlobLength,
        /*allocator=*/nullptr, &value, /*bytes_read=*/nullptr);
    if (i == 0) {
      ASSERT_OK(status);
      EXPECT_EQ(value->data(), records[i].stored_payload);
    } else {
      ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    }
  }

  // The stored-byte read checks the first record and returns its checksum.
  std::array<Slice, 2> payloads;
  std::array<Status, 2> statuses;
  std::array<StoredRelocationFileReadRequest, 2> requests;
  for (size_t i = 0; i < requests.size(); ++i) {
    requests[i].origin_file_number = records[i].origin_file_number;
    requests[i].original_value_offset = records[i].original_value_offset;
    requests[i].stored_value_size = records[i].stored_payload.size();
    requests[i].compression = records[i].compression;
    requests[i].stored_payload = &payloads[i];
    requests[i].status = &statuses[i];
  }
  CoalescedReadBuffers buffers;
  reader->relocation()->MultiGetStoredBlobs(
      ReadOptions(), /*coalesce_bytes=*/4096, requests.size(), requests.data(),
      /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
  ASSERT_OK(statuses[0]);
  EXPECT_EQ(payloads[0], first_value);
  EXPECT_EQ(requests[0].record_checksum, checksums[0]);
  ASSERT_TRUE(statuses[1].IsCorruption()) << statuses[1].ToString();
  EXPECT_TRUE(payloads[1].empty());
}

TEST_F(BlobFileReaderTest, RejectsOversizedCompressedBlobBeforeAllocation) {
  if (!CompressionTypeSupported(kZlibCompression)) {
    ROCKSDB_GTEST_SKIP("Zlib is required for this test");
    return;
  }
  std::string stored_value;
  PutVarint64(&stored_value, std::numeric_limits<uint64_t>::max());
  const std::shared_ptr<Decompressor> decompressor =
      GetBuiltinV2CompressionManager()->GetDecompressorOptimizeFor(
          kZlibCompression);
  std::unique_ptr<BlobContents> result;
  ASSERT_TRUE(UncompressBlobContentsIfNeeded(
                  stored_value, kZlibCompression, decompressor.get(),
                  /*allocator=*/nullptr, mock_env_->GetSystemClock().get(),
                  /*statistics=*/nullptr, &result)
                  .IsCorruption());
  ASSERT_EQ(result, nullptr);
}

TEST_F(BlobFileReaderTest,
       RejectsUnsupportedRelocationComparatorBeforeWritingPrefix) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(
          mock_env_.get(),
          "BlobFileReaderTest_RejectsUnsupportedRelocationComparator"),
      0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);

  const auto verify_rejected = [&](const Comparator* user_comparator,
                                   const std::string& db_id,
                                   const std::string& db_session_id,
                                   uint64_t file_number) {
    const std::string file_path =
        BlobFileName(immutable_options.cf_paths.front().path, file_number);
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                    &file, /*dbg=*/nullptr));
    std::unique_ptr<WritableFileWriter> writer =
        std::make_unique<WritableFileWriter>(
            std::move(file), file_path, FileOptions(), immutable_options.clock);
    const InternalKeyComparator comparator(user_comparator);
    std::unique_ptr<BlockBasedTableBuilder> builder;
    BlobRelocationTableFileInfo file_info;
    file_info.column_family_id = 1;
    file_info.column_family_name = kDefaultColumnFamilyName;
    file_info.db_id = db_id;
    file_info.db_session_id = db_session_id;
    file_info.file_number = file_number;
    ASSERT_TRUE(NewBlobRelocationTableBuilder(
                    immutable_options, mutable_cf_options, table_options,
                    ReadOptions(), WriteOptions(), comparator, file_info,
                    writer.get(), &builder)
                    .IsInvalidArgument());
    ASSERT_EQ(builder, nullptr);
    ASSERT_OK(writer->Close(IOOptions(), /*dbg=*/nullptr));
    uint64_t file_size = 1;
    ASSERT_OK(immutable_options.fs->GetFileSize(file_path, IOOptions(),
                                                &file_size, /*dbg=*/nullptr));
    EXPECT_EQ(file_size, 0U);
  };

  verify_rejected(ReverseBytewiseComparator(), "test-db", "test-session",
                  /*file_number=*/301);
  verify_rejected(test::BytewiseComparatorWithU64TsWrapper(), "test-db",
                  "test-session",
                  /*file_number=*/302);
  verify_rejected(BytewiseComparator(), "test-db", /*db_session_id=*/"",
                  /*file_number=*/303);
}

TEST_F(BlobFileReaderTest,
       RelocationFilePersistsItsDedicatedComparatorMetadata) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(
          mock_env_.get(),
          "BlobFileReaderTest_RelocationFileDedicatedComparatorMetadata"),
      0);
  options.enable_blob_files = true;
  options.comparator = test::BytewiseComparatorWithU64TsWrapper();
  options.persist_user_defined_timestamps = true;
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  const std::string value = "value";
  const std::vector<RelocationTestRecord> records{{/*origin_file_number=*/100,
                                                   /*original_value_offset=*/7,
                                                   value, kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      /*column_family_id=*/1, /*blob_file_number=*/304, records,
                      &metadata, &file_size);
  EXPECT_GT(file_size, 0U);
}

TEST_F(BlobFileReaderTest, RelocationFileForcesContextChecksums) {
  // A relocation file built from a CF with format_version < 6 still uses
  // context checksums, so its block checksums depend on the block offset.
  // Record checksums use the value's stable identity as their context instead
  // (see RelocationRecordChecksumIsBoundToStableIdentity).
  BlockBasedTableOptions newer;
  newer.format_version = 7;
  ASSERT_EQ(MakeBlobRelocationTableOptions(newer).format_version, 7U);

  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_RelocationContextChecksums"),
      0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  table_options.format_version = 5;
  table_options.checksum = kCRC32c;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  ASSERT_EQ(MakeBlobRelocationTableOptions(table_options).format_version, 6U);

  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint64_t relocation_file_number = 301;
  const std::vector<RelocationTestRecord> records{{/*origin_file_number=*/100,
                                                   /*original_value_offset=*/10,
                                                   "value", kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  ASSERT_NO_FATAL_FAILURE(
      WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                          /*column_family_id=*/1, relocation_file_number,
                          records, &metadata, &file_size));

  const std::string path = BlobFileName(immutable_options.cf_paths.front().path,
                                        relocation_file_number);
  std::unique_ptr<FSRandomAccessFile> file;
  ASSERT_OK(immutable_options.fs->NewRandomAccessFile(path, FileOptions(),
                                                      &file, nullptr));
  RandomAccessFileReader reader(std::move(file), path);
  Footer footer;
  ASSERT_OK(ReadFooterFromFile(IOOptions(), &reader, *immutable_options.fs,
                               /*prefetch_buffer=*/nullptr, file_size,
                               &footer));
  EXPECT_GE(footer.format_version(), 6U);
  EXPECT_NE(footer.base_context_checksum(), 0U);
}

TEST(BlobRelocationChecksumSeedTest, KnownAnswers) {
  // BlobRelocationChecksumSeed() is part of the on-disk format: a relocation
  // record checksum is computed with it, so a change of the function makes
  // every existing relocation file unreadable. The expected values below were
  // computed outside RocksDB, with a separate implementation of murmur3
  // fmix32 of (Lower32(origin) ^ Upper32(origin)), where a result of 0 becomes
  // 0x9e3779b9.
  const std::vector<std::pair<uint64_t, uint32_t>> cases{
      {1, 0x514e28b7U},
      {12, 0x7c88ad73U},
      {13, 0x95bb7d92U},
      // 2^32 folds to 0 ^ 1 = 1, so it has the seed of origin 1.
      {uint64_t{1} << 32, 0x514e28b7U},
      // 2^32 + 1 folds to 1 ^ 1 = 0. fmix32(0) is 0, and a base of 0 turns the
      // checksum context off, so the seed is the fixed value 0x9e3779b9.
      {(uint64_t{1} << 32) + 1, 0x9e3779b9U},
      // Origin 0 is never a real file number, but it also folds to 0.
      {0, 0x9e3779b9U},
      {0x123456789abcdef0ULL, 0x1d6ef8aeU}};
  for (const auto& [origin, seed] : cases) {
    SCOPED_TRACE("origin " + std::to_string(origin));
    EXPECT_EQ(BlobRelocationChecksumSeed(origin), seed);
  }
}

TEST(BlobRelocationChecksumSeedTest, MixStopsCrossOriginContextMatch) {
  // The record checksum context of a value is ChecksumModifierForContext(base,
  // offset) = base ^ (Lower32(offset) + Upper32(offset)). With the raw origin
  // number as the base, (origin 12, offset 1000) and (origin 13, offset 1001)
  // get the same modifier (12 ^ 1000 = 13 ^ 1001 = 996). So a location entry
  // that points at the record of the other value would pass the check. The
  // mixed seed gives the two values different modifiers.
  // RelocationRecordChecksumIsBoundToStableIdentity reads such a misdirected
  // record from a relocation file.
  EXPECT_EQ(ChecksumModifierForContext(12, 1000),
            ChecksumModifierForContext(13, 1001));
  EXPECT_NE(ChecksumModifierForContext(BlobRelocationChecksumSeed(12), 1000),
            ChecksumModifierForContext(BlobRelocationChecksumSeed(13), 1001));
}

TEST_F(BlobFileReaderTest, RelocationRecordChecksumIsBoundToStableIdentity) {
  // A relocation record checksum uses the value's stable identity (origin and
  // original offset) as its context. This test writes four values of the same
  // size, then reads the value (origin 12, offset 1000) while a sync point
  // moves the file read to the record of another value. This is what a read
  // gets when its location entry has a wrong record offset: a valid record of
  // the same file, written for another identity. The other values:
  //   - (origin 12, offset 1100): same origin, another offset;
  //   - (origin 14, offset 1000): another origin, same offset;
  //   - (origin 13, offset 1001): with raw origin numbers as the base, this
  //     value and (origin 12, offset 1000) would have the same context (see
  //     MixStopsCrossOriginContextMatch).
  // With verify_checksums, every moved read fails with Corruption, and the
  // read without a move is OK. Without verify_checksums, a whole read checks
  // no checksum, so a moved read returns the other value.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "RelocationStableIdentity"), 0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t kColumnFamilyId = 1;
  constexpr uint64_t kFileNumber = 400;
  const std::vector<std::string> payloads{
      "relocated-value-0", "relocated-value-1", "relocated-value-2",
      "relocated-value-3"};
  const std::vector<RelocationTestRecord> records{
      {12, 1000, payloads[0], kNoCompression},
      {12, 1100, payloads[1], kNoCompression},
      {13, 1001, payloads[2], kNoCompression},
      {14, 1000, payloads[3], kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      kColumnFamilyId, kFileNumber, records, &metadata,
                      &file_size);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(), kColumnFamilyId,
      RelocationPhysicalFile(kFileNumber, file_size, metadata),
      /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader));
  // The record of a value starts with its stored bytes, so the file offset of
  // a payload is the offset of its record.
  std::string file_contents;
  ASSERT_OK(ReadFileToString(
      immutable_options.fs.get(),
      BlobFileName(immutable_options.cf_paths.front().path, kFileNumber),
      &file_contents));
  std::vector<uint64_t> record_offsets;
  for (const std::string& payload : payloads) {
    const size_t pos = file_contents.find(payload);
    ASSERT_NE(pos, std::string::npos);
    record_offsets.push_back(pos);
  }
  // This pins the on-disk format of a record checksum: the writer uses the
  // stable identity (origin 12, offset 1000) as the checksum context, not the
  // file offset of the record. The record is the payload, then the
  // compression byte, then the 4-byte checksum.
  {
    const size_t payload_size = payloads[0].size();
    ASSERT_LE(record_offsets[0] + payload_size + kSimpleGen2BlobTrailerSize,
              file_contents.size());
    const char* const record = file_contents.data() + record_offsets[0];
    const char compression_byte = record[payload_size];
    EXPECT_EQ(compression_byte, static_cast<char>(kNoCompression));
    const uint32_t expected =
        ComputeBuiltinChecksumWithLastByte(kCRC32c, record, payload_size,
                                           compression_byte) +
        ChecksumModifierForContext(BlobRelocationChecksumSeed(12), 1000);
    EXPECT_EQ(DecodeFixed32(record + payload_size + 1), expected);
  }

  std::string encoded;
  BlobIndex::EncodeIndirectBlob(&encoded, 12,
                                {.origin_file_number = 12,
                                 .original_value_offset = 1000,
                                 .stored_value_size = payloads[0].size(),
                                 .compression = kNoCompression});
  BlobIndex index;
  ASSERT_OK(index.DecodeFrom(encoded));
  const auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  for (size_t target = 0; target < records.size(); ++target) {
    SCOPED_TRACE("read moved to record " + std::to_string(target));
    std::atomic<size_t> moved{0};
    SyncPoint::GetInstance()->SetCallBack(
        "MultiReadGen2:Requests", [&](void* arg) {
          auto* const reads = static_cast<std::vector<FSReadRequest>*>(arg);
          ASSERT_EQ(reads->size(), 1U);
          ASSERT_EQ((*reads)[0].offset, record_offsets[0]);
          (*reads)[0].offset = record_offsets[target];
          ++moved;
        });
    SyncPoint::GetInstance()->EnableProcessing();

    ReadOptions verify;
    verify.verify_checksums = true;
    std::unique_ptr<BlobContents> value;
    const Status status = GetFromRelocationFile(
        *reader, verify, index, /*range_offset=*/0, kWholeBlobLength,
        /*allocator=*/nullptr, &value, /*bytes_read=*/nullptr);
    if (target == 0) {
      ASSERT_OK(status);
      EXPECT_EQ(value->data(), payloads[0]);
    } else {
      ASSERT_TRUE(status.IsCorruption()) << status.ToString();
      EXPECT_NE(status.ToString().find("checksum mismatch"), std::string::npos)
          << status.ToString();
      EXPECT_EQ(value, nullptr);
    }

    ReadOptions no_verify;
    no_verify.verify_checksums = false;
    value.reset();
    ASSERT_OK(GetFromRelocationFile(*reader, no_verify, index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr));
    EXPECT_EQ(value->data(), payloads[target]);
    EXPECT_EQ(moved.load(), 2U);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
}

TEST_F(BlobFileReaderTest, RelocationStableCacheFillChecksRecord) {
  // Background: an indirect BlobIndex holds no checksum of its value. For a
  // relocated value, the record checksum in the relocation file is the only
  // check. So a whole read that puts the value into the stable blob cache (a
  // blob cache and fill_cache) must run this check, even with
  // verify_checksums=false. Otherwise a damaged value could get into the
  // cache, and later reads would use it without any check. See
  // StableCacheFillChecksRecordWithoutVerifyChecksums in blob_source_test.cc
  // for the same rule on a normal blob file.
  //
  // This test changes one payload byte of a record on disk, then checks:
  // 1. A whole read that fills the cache returns Corruption and caches
  //    nothing, with Get and MultiGet.
  // 2. A whole read with fill_cache=false and verify_checksums=false checks
  //    nothing, as in base RocksDB, so it returns the damaged bytes.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "RelocationStableCacheFill"), 0);
  options.enable_blob_files = true;
  options.blob_cache = NewLRUCache(1 << 20);
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t kColumnFamilyId = 1;
  constexpr uint64_t kFileNumber = 410;
  constexpr uint64_t kOrigin = 12;
  constexpr uint64_t kOriginalOffset = 1000;
  const std::string payload = "relocated-value-to-damage";
  const std::vector<RelocationTestRecord> records{
      {kOrigin, kOriginalOffset, payload, kNoCompression}};
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  ASSERT_NO_FATAL_FAILURE(WriteRelocationFile(
      immutable_options, mutable_cf_options, table_options, kColumnFamilyId,
      kFileNumber, records, &metadata, &file_size));

  // Change the middle byte of the payload on disk. The record starts with the
  // payload, so the payload position in the file is the record offset.
  const size_t damaged_byte = payload.size() / 2;
  std::string damaged_payload = payload;
  damaged_payload[damaged_byte] ^= 1;
  {
    const std::string path =
        BlobFileName(immutable_options.cf_paths.front().path, kFileNumber);
    std::string contents;
    ASSERT_OK(ReadFileToString(immutable_options.fs.get(), path, &contents));
    ASSERT_EQ(contents.size(), file_size);
    const size_t pos = contents.find(payload);
    ASSERT_NE(pos, std::string::npos);
    contents[pos + damaged_byte] ^= 1;
    ASSERT_OK(WriteStringToFile(immutable_options.fs.get(), contents, path,
                                /*should_sync=*/true));
  }

  // A relocation file needs a BlobFileCache with a session id.
  std::shared_ptr<Cache> file_cache = NewLRUCache(1024);
  FileOptions file_options;
  // BlobSource keeps references to the DB id and the session id, so both must
  // outlive it.
  const std::string db_id = "relocation-test-db";
  const std::string db_session_id = "relocation-test-session";
  BlobFileCache blob_file_cache(
      file_cache.get(), &immutable_options, &file_options, kColumnFamilyId,
      /*blob_file_read_hist=*/nullptr, /*io_tracer=*/nullptr, db_session_id,
      /*block_cache_tracer=*/nullptr);
  BlobSource blob_source(immutable_options, mutable_cf_options, db_id,
                         db_session_id, &blob_file_cache);
  const BlobPhysicalFile file =
      RelocationPhysicalFile(kFileNumber, file_size, metadata);

  std::string encoded;
  BlobIndex::EncodeIndirectBlob(&encoded, kOrigin,
                                {.origin_file_number = kOrigin,
                                 .original_value_offset = kOriginalOffset,
                                 .stored_value_size = payload.size(),
                                 .compression = kNoCompression});
  BlobIndex index;
  ASSERT_OK(index.DecodeFrom(encoded));

  const std::string user_key = "key";
  PinnableSlice value;
  uint64_t bytes_read = 0;
  const auto get = [&](const ReadOptions& read_options) {
    value.Reset();
    return blob_source.GetIndirectBlob(
        read_options, user_key, index, file, mutable_cf_options,
        /*range_offset=*/0, kWholeBlobLength, /*prefetch_buffer=*/nullptr,
        &value, &bytes_read, /*cache_checked=*/false);
  };
  const auto multi_get = [&](const ReadOptions& read_options) {
    value.Reset();
    Status status;
    IndirectBlobReadRequest request;
    request.user_key = user_key;
    request.blob_index = &index;
    request.result = &value;
    request.status = &status;
    blob_source.MultiGetIndirectBlobFromOneFile(
        read_options, file, mutable_cf_options, /*num_requests=*/1, &request,
        &bytes_read);
    return status;
  };
  const auto expect_not_cached = [&]() {
    PinnableSlice cached;
    EXPECT_TRUE(blob_source
                    .GetIndirectBlobFromCache(index, /*range_offset=*/0,
                                              kWholeBlobLength, &cached)
                    .IsNotFound());
  };

  ReadOptions read_options;
  read_options.verify_checksums = false;

  // 1. A whole read that fills the stable cache checks the record.
  read_options.fill_cache = true;
  Status status = get(read_options);
  EXPECT_TRUE(status.IsCorruption()) << status.ToString();
  EXPECT_TRUE(value.empty());
  expect_not_cached();
  status = multi_get(read_options);
  EXPECT_TRUE(status.IsCorruption()) << status.ToString();
  EXPECT_TRUE(value.empty());
  expect_not_cached();

  // 2. Without a cache fill and without verify_checksums, nothing is checked.
  read_options.fill_cache = false;
  ASSERT_OK(get(read_options));
  EXPECT_EQ(value, damaged_payload);
  ASSERT_OK(multi_get(read_options));
  EXPECT_EQ(value, damaged_payload);
  expect_not_cached();
}

TEST_F(BlobFileReaderTest, StartBlobRelocationFileRequiresCRC32c) {
  // The record checksum is the only check of a relocated value, so a
  // relocation file always uses kCRC32c. MakeBlobRelocationTableOptions()
  // sets it, and StartBlobRelocationFile() rejects a builder whose table
  // options have another checksum type. This test builds the builder like
  // NewBlobRelocationTableBuilder() does, but keeps the checksum type.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "StartRelocationChecksum"), 0);
  const ImmutableOptions immutable_options(options);
  constexpr uint64_t kFileNumber = 300;
  for (const ChecksumType type :
       {kCRC32c, kNoChecksum, kxxHash, kxxHash64, kXXH3}) {
    SCOPED_TRACE("checksum type " + std::to_string(type));
    BlockBasedTableOptions table_options;
    table_options.format_version = 7;
    table_options.checksum = type;
    EXPECT_EQ(MakeBlobRelocationTableOptions(table_options).checksum, kCRC32c);

    MutableCFOptions mutable_cf_options(options);
    mutable_cf_options.table_factory =
        std::make_shared<BlockBasedTableFactory>(table_options);
    const std::string file_path =
        BlobFileName(immutable_options.cf_paths.front().path, kFileNumber);
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                    &file, /*dbg=*/nullptr));
    WritableFileWriter writer(std::move(file), file_path, FileOptions(),
                              immutable_options.clock);
    const InternalKeyComparator comparator(BytewiseComparator());
    InternalTblPropCollFactories collectors;
    EmbeddedBlobSstBuilderOptions embedded_options;
    embedded_options.min_blob_size = 0;
    // TableBuilderOptions keeps references to these, so they must outlive the
    // builder.
    const ReadOptions read_options;
    const WriteOptions write_options;
    const CompressionOptions compression_options;
    const TableBuilderOptions builder_options(
        immutable_options, mutable_cf_options, read_options, write_options,
        comparator, &collectors, kNoCompression, compression_options,
        /*_column_family_id=*/1, kDefaultColumnFamilyName, /*_level=*/-1,
        kUnknownNewestKeyTime, /*_is_bottommost=*/false,
        TableFileCreationReason::kMisc, /*_oldest_key_time=*/0, "test-db",
        "test-session", /*_target_file_size=*/0, kFileNumber,
        kMaxSequenceNumber, Slice(), /*_is_remote_compaction=*/false,
        &embedded_options);
    std::unique_ptr<BlockBasedTableBuilder> builder(
        static_cast_with_check<BlockBasedTableBuilder>(
            mutable_cf_options.table_factory->NewTableBuilder(builder_options,
                                                              &writer)));
    const Status status = builder->StartBlobRelocationFile();
    if (type == kCRC32c) {
      EXPECT_OK(status);
    } else {
      EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    }
    builder->Abandon();
  }
}

TEST_F(BlobFileReaderTest, RelocationReaderRejectsNonCRC32cFile) {
  // The relocation builder cannot write a file with another checksum type
  // (see StartBlobRelocationFileRequiresCRC32c). So this test writes a normal
  // table file with a block based table builder under the relocation file
  // name, and opens it as a relocation file. The table opens, and then
  // BlobRelocationFileReader::Open() checks the footer checksum type. A file
  // with kxxHash64 fails that check. A kCRC32c file passes it and fails later,
  // because a normal table file has no relocation directory.
  for (const ChecksumType type : {kCRC32c, kxxHash64}) {
    SCOPED_TRACE("checksum type " + std::to_string(type));
    Options options;
    options.env = mock_env_.get();
    options.cf_paths.emplace_back(
        test::PerThreadDBPath(mock_env_.get(),
                              "RelocationChecksumType" + std::to_string(type)),
        0);
    BlockBasedTableOptions table_options;
    table_options.format_version = 7;
    table_options.checksum = type;
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    const ImmutableOptions immutable_options(options);
    const MutableCFOptions mutable_cf_options(options);
    constexpr uint64_t kFileNumber = 300;
    constexpr uint32_t kColumnFamilyId = 1;
    const std::string file_path =
        BlobFileName(immutable_options.cf_paths.front().path, kFileNumber);
    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(immutable_options.fs->NewWritableFile(file_path, FileOptions(),
                                                    &file, /*dbg=*/nullptr));
    WritableFileWriter writer(std::move(file), file_path, FileOptions(),
                              immutable_options.clock);
    const InternalKeyComparator comparator(BytewiseComparator());
    InternalTblPropCollFactories collectors;
    // TableBuilderOptions keeps references to these, so they must outlive the
    // builder.
    const ReadOptions read_options;
    const WriteOptions write_options;
    const CompressionOptions compression_options;
    const TableBuilderOptions builder_options(
        immutable_options, mutable_cf_options, read_options, write_options,
        comparator, &collectors, kNoCompression, compression_options,
        kColumnFamilyId, kDefaultColumnFamilyName, /*_level=*/-1,
        kUnknownNewestKeyTime, /*_is_bottommost=*/false,
        TableFileCreationReason::kMisc, /*_oldest_key_time=*/0, "test-db",
        "test-session", /*_target_file_size=*/0, kFileNumber);
    std::unique_ptr<TableBuilder> builder(
        mutable_cf_options.table_factory->NewTableBuilder(builder_options,
                                                          &writer));
    builder->Add(InternalKey("key", 0, kTypeValue).Encode(), "value");
    ASSERT_OK(builder->Finish());
    const TableProperties properties = builder->GetTableProperties();
    ASSERT_OK(writer.Close(IOOptions()));
    uint64_t file_size = 0;
    ASSERT_OK(immutable_options.fs->GetFileSize(file_path, IOOptions(),
                                                &file_size, /*dbg=*/nullptr));
    const BlobPhysicalFile physical_file{
        BlobFileOpenInfo{kFileNumber, Slice(), Slice()}, file_size,
        /*is_relocation=*/true,
        FileMetaData::CalculateTailSize(file_size, properties),
        /*directory_digest=*/0};
    std::unique_ptr<BlobFileReader> reader;
    const Status status = OpenRelocationReader(
        immutable_options, read_options, FileOptions(), kColumnFamilyId,
        physical_file, /*db_session_id=*/"reader", table_options,
        mutable_cf_options.compression_manager.get(), &reader);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    const bool checksum_error =
        status.ToString().find("checksum type is not CRC32C") !=
        std::string::npos;
    EXPECT_EQ(checksum_error, type != kCRC32c) << status.ToString();
  }
}

TEST_F(BlobFileReaderTest, RelocationFileMultiOriginCompressedRoundTrip) {
  if (!CompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD is required for this test");
    return;
  }
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(
          mock_env_.get(),
          "BlobFileReaderTest_RelocationFileMultiOriginCompressedRoundTrip"),
      0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  table_options.checksum = kCRC32c;
  table_options.block_cache = NewLRUCache(1 << 20);
  options.blob_cache = NewLRUCache(1 << 20);
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));

  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t relocation_file_number = 300;
  constexpr uint64_t first_origin = 100;
  constexpr uint64_t second_origin = 200;
  const std::string first_value = "uncompressed-value";
  const std::string second_value(4096, 'z');
  const std::string third_value = "other-origin";

  std::unique_ptr<Compressor> compressor =
      GetBuiltinV2CompressionManager()->GetCompressor({}, kZSTD);
  GrowableBuffer compressed_second_buffer;
  ASSERT_OK(LegacyForceBuiltinCompression(*compressor, /*working_area=*/nullptr,
                                          second_value,
                                          &compressed_second_buffer));
  const std::string compressed_second =
      compressed_second_buffer.AsSlice().ToString();
  // Values of one origin do not overlap: the second one starts after the end
  // of the first one, with a 40-byte gap like a record header and a key.
  const uint64_t second_offset = 10 + first_value.size() + 40;
  const std::vector<RelocationTestRecord> records{
      {first_origin, 10, first_value, kNoCompression},
      {first_origin, second_offset, compressed_second, kZSTD},
      {second_origin, 7, third_value, kNoCompression}};

  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  const BlobRelocationDirectory directory = DecodeDirectory(metadata);
  ASSERT_EQ(directory.origins().size(), 2U);
  ASSERT_EQ(directory.total_entries(), records.size());
  ASSERT_EQ(directory.total_record_bytes(),
            first_value.size() + compressed_second.size() + third_value.size() +
                records.size() * kSimpleGen2BlobTrailerSize);
  const BlobPhysicalFile physical_file =
      RelocationPhysicalFile(relocation_file_number, file_size, metadata);

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  read_options.verify_checksums = true;
  ASSERT_OK(OpenRelocationReader(
      immutable_options, read_options, FileOptions(), column_family_id,
      physical_file, /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader));
  ASSERT_NE(reader, nullptr);
  ASSERT_NE(reader->relocation(), nullptr);

  const auto open_invalid = [&](uint32_t cf_id, const BlobPhysicalFile& file,
                                const std::string& db_session_id) {
    std::unique_ptr<BlobFileReader> invalid_reader;
    return OpenRelocationReader(immutable_options, read_options, FileOptions(),
                                cf_id, file, db_session_id, table_options,
                                mutable_cf_options.compression_manager.get(),
                                &invalid_reader);
  };
  ASSERT_TRUE(
      open_invalid(column_family_id, physical_file, /*db_session_id=*/"")
          .IsInvalidArgument());
  BlobPhysicalFile wrong_digest = physical_file;
  wrong_digest.directory_digest ^= 1;
  ASSERT_TRUE(
      open_invalid(column_family_id, wrong_digest, "reader").IsCorruption());
  BlobPhysicalFile wrong_size = physical_file;
  ++wrong_size.file_size;
  ASSERT_TRUE(
      open_invalid(column_family_id, wrong_size, "reader").IsCorruption());
  ASSERT_TRUE(open_invalid(column_family_id + 1, physical_file, "reader")
                  .IsCorruption());

  // A directory that names a served file or an origin that is not older
  // than the file itself is rejected at open, even with valid checksums.
  const auto open_crafted = [&](const std::function<void(std::string*)>& edit) {
    std::string crafted = metadata.encoded_directory;
    edit(&crafted);
    constexpr size_t kDigestedHeaderOffset = 8;
    constexpr size_t kDirectoryDigestOffset = 40;
    constexpr size_t kHeaderChecksumOffset = 44;
    constexpr size_t kDirectoryHeaderSize = 48;
    const uint32_t header_crc =
        crc32c::Value(crafted.data() + kDigestedHeaderOffset,
                      kDirectoryDigestOffset - kDigestedHeaderOffset);
    EncodeFixed32(
        crafted.data() + kDirectoryDigestOffset,
        crc32c::Extend(header_crc, crafted.data() + kDirectoryHeaderSize,
                       crafted.size() - kDirectoryHeaderSize));
    EncodeFixed32(crafted.data() + kHeaderChecksumOffset,
                  crc32c::Value(crafted.data(), kHeaderChecksumOffset));
    BlobRelocationDirectory crafted_directory;
    Status status =
        BlobRelocationDirectory::DecodeFrom(crafted, &crafted_directory);
    if (!status.ok()) {
      return status;
    }
    SyncPoint::GetInstance()->SetCallBack(
        "BlobRelocationFileReader::Open:EncodedDirectory",
        [&](void* arg) { *static_cast<Slice*>(arg) = crafted; });
    SyncPoint::GetInstance()->EnableProcessing();
    BlobPhysicalFile crafted_file = physical_file;
    crafted_file.directory_digest = crafted_directory.directory_digest();
    status = open_invalid(column_family_id, crafted_file, "reader");
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    return status;
  };
  {
    // The last served file is the file itself.
    const Status status = open_crafted([&](std::string* crafted) {
      EncodeFixed64(crafted->data() + crafted->size() - sizeof(uint64_t),
                    relocation_file_number);
    });
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("not older"), std::string::npos)
        << status.ToString();
  }
  {
    // The last origin is the file itself.
    const Status status = open_crafted([&](std::string* crafted) {
      constexpr size_t kOriginCountOffset = 8;
      constexpr size_t kDirectoryHeaderSize = 48;
      constexpr size_t kOriginEntrySize = 40;
      const uint64_t origin_count =
          DecodeFixed64(crafted->data() + kOriginCountOffset);
      EncodeFixed64(crafted->data() + kDirectoryHeaderSize +
                        (origin_count - 1) * kOriginEntrySize,
                    relocation_file_number);
    });
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("not older"), std::string::npos)
        << status.ToString();
  }

  // `stored_size` and `compression` may differ from the record to build
  // invalid indexes.
  const auto make_index = [](uint64_t origin, uint64_t original_offset,
                             uint64_t stored_size,
                             CompressionType compression) {
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(&encoded, origin,
                                  {.origin_file_number = origin,
                                   .original_value_offset = original_offset,
                                   .stored_value_size = stored_size,
                                   .compression = compression});
    BlobIndex index;
    EXPECT_OK(index.DecodeFrom(encoded));
    return index;
  };
  const BlobIndex first_index =
      make_index(first_origin, 10, first_value.size(), kNoCompression);
  const BlobIndex second_index =
      make_index(first_origin, second_offset, compressed_second.size(), kZSTD);
  const BlobIndex third_index =
      make_index(second_origin, 7, third_value.size(), kNoCompression);

  // The reader keeps only the directory totals and digest.
  EXPECT_EQ(reader->relocation()->total_entries(), records.size());
  EXPECT_EQ(reader->relocation()->total_record_bytes(),
            directory.total_record_bytes());
  EXPECT_EQ(reader->relocation()->directory_digest(),
            directory.directory_digest());
  // A value of an origin the file does not hold (below, between and above its
  // origins), or a missing offset of a held origin: the key lookup misses.
  for (const auto& missing : std::vector<std::pair<uint64_t, uint64_t>>{
           {50, 10}, {150, 10}, {250, 10}, {first_origin, 15}}) {
    SCOPED_TRACE(std::to_string(missing.first) + ":" +
                 std::to_string(missing.second));
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(&encoded, relocation_file_number,
                                  {.origin_file_number = missing.first,
                                   .original_value_offset = missing.second,
                                   .stored_value_size = first_value.size(),
                                   .compression = kNoCompression});
    BlobIndex missing_index;
    ASSERT_OK(missing_index.DecodeFrom(encoded));
    std::unique_ptr<BlobContents> missing_value;
    uint64_t missing_bytes = 0;
    const Status status = GetFromRelocationFile(
        *reader, read_options, missing_index, /*range_offset=*/0,
        kWholeBlobLength, /*allocator=*/nullptr, &missing_value,
        &missing_bytes);
    ASSERT_TRUE(status.IsCorruption()) << status.ToString();
    ASSERT_NE(status.ToString().find("entry is missing"), std::string::npos)
        << status.ToString();
  }

  std::array<Slice, 3> stored_payloads;
  std::array<Status, 3> stored_statuses;
  const auto stored_request =
      [](uint64_t origin, uint64_t original_offset, const Slice& stored_value,
         CompressionType compression, Slice* payload, Status* status) {
        StoredRelocationFileReadRequest request;
        request.origin_file_number = origin;
        request.original_value_offset = original_offset;
        request.stored_value_size = stored_value.size();
        request.compression = compression;
        request.stored_payload = payload;
        request.status = status;
        return request;
      };
  std::array<StoredRelocationFileReadRequest, 3> stored_requests{
      stored_request(first_origin, 10, first_value, kNoCompression,
                     &stored_payloads[0], &stored_statuses[0]),
      stored_request(first_origin, second_offset, compressed_second, kZSTD,
                     &stored_payloads[1], &stored_statuses[1]),
      stored_request(second_origin, 7, third_value, kNoCompression,
                     &stored_payloads[2], &stored_statuses[2])};
  // A stored size that does not match the location entry fails only that
  // request.
  ++stored_requests[2].stored_value_size;
  uint64_t stored_bytes_read = 0;
  CoalescedReadBuffers stored_buffers;
  reader->relocation()->MultiGetStoredBlobs(
      read_options, /*coalesce_bytes=*/4096, stored_requests.size(),
      stored_requests.data(), /*max_stored_value_size=*/1 << 20,
      &stored_buffers, &stored_bytes_read);
  ASSERT_OK(stored_statuses[0]);
  ASSERT_OK(stored_statuses[1]);
  ASSERT_TRUE(stored_statuses[2].IsCorruption());
  EXPECT_EQ(stored_payloads[0], first_value);
  EXPECT_EQ(stored_payloads[1], Slice(compressed_second));
  EXPECT_TRUE(stored_payloads[2].empty());
  EXPECT_EQ(stored_bytes_read, first_value.size() + compressed_second.size() +
                                   2 * kSimpleGen2BlobTrailerSize);

  // Each good read returns its record checksum: the checksum of the stored
  // bytes and the compression byte, with the value's stable identity as the
  // context (BlobRelocationRecordChecksum()).
  EXPECT_EQ(stored_requests[0].record_checksum,
            BlobRelocationRecordChecksum(
                crc32c::Value(first_value.data(), first_value.size()),
                kNoCompression, first_origin, 10));
  EXPECT_EQ(
      stored_requests[1].record_checksum,
      BlobRelocationRecordChecksum(
          crc32c::Value(compressed_second.data(), compressed_second.size()),
          kZSTD, first_origin, second_offset));

  --stored_requests[2].stored_value_size;
  for (Slice& payload : stored_payloads) {
    payload.clear();
  }
  stored_requests[1].stored_payload = nullptr;
  stored_bytes_read = 0;
  CoalescedReadBuffers validate_buffers;
  reader->relocation()->MultiGetStoredBlobs(
      read_options, /*coalesce_bytes=*/4096, stored_requests.size(),
      stored_requests.data(), /*max_stored_value_size=*/1 << 20,
      &validate_buffers, &stored_bytes_read);
  ASSERT_OK(stored_statuses[0]);
  ASSERT_OK(stored_statuses[1]);
  ASSERT_OK(stored_statuses[2]);
  EXPECT_EQ(stored_payloads[0], first_value);
  EXPECT_TRUE(stored_payloads[1].empty());
  EXPECT_EQ(stored_payloads[2], third_value);
  EXPECT_EQ(stored_bytes_read, directory.total_record_bytes());
  stored_requests[1].stored_payload = &stored_payloads[1];

  // Corrupt location entries: a sync point points the second value at the
  // record of the first, so the two records overlap. The second request gets
  // Corruption (not InvalidArgument, which means a caller error), and the
  // other two values are still read.
  SyncPoint::GetInstance()->SetCallBack(
      "BlobRelocationFileReader::MultiGetStoredBlobs:FoundIndexes",
      [](void* arg) {
        auto* const indexes = static_cast<std::vector<BlobIndex>*>(arg);
        (*indexes)[1] = (*indexes)[0];
      });
  SyncPoint::GetInstance()->EnableProcessing();
  CoalescedReadBuffers overlap_buffers;
  reader->relocation()->MultiGetStoredBlobs(
      read_options, /*coalesce_bytes=*/4096, stored_requests.size(),
      stored_requests.data(), /*max_stored_value_size=*/1 << 20,
      &overlap_buffers, &stored_bytes_read);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(stored_statuses[0]);
  ASSERT_EQ(stored_statuses[1].code(), Status::Code::kCorruption)
      << stored_statuses[1].ToString();
  ASSERT_OK(stored_statuses[2]);

  std::unique_ptr<BlobContents> value;
  uint64_t bytes_read = 0;
  ASSERT_OK(GetFromRelocationFile(*reader, read_options, first_index,
                                  /*range_offset=*/0, kWholeBlobLength,
                                  /*allocator=*/nullptr, &value, &bytes_read));
  EXPECT_EQ(value->data(), first_value);
  EXPECT_EQ(bytes_read, first_value.size() + kSimpleGen2BlobTrailerSize);

  value.reset();
  ASSERT_OK(GetFromRelocationFile(*reader, read_options, first_index,
                                  /*range_offset=*/2, /*range_length=*/5,
                                  /*allocator=*/nullptr, &value, &bytes_read));
  EXPECT_EQ(value->data(), Slice(first_value.data() + 2, 5));
  EXPECT_EQ(bytes_read, 5U);

  // As in base RocksDB, a range of a compressed value is not supported: a
  // byte range cannot be decompressed alone. A whole read of the value works.
  value.reset();
  EXPECT_TRUE(GetFromRelocationFile(*reader, read_options, second_index,
                                    /*range_offset=*/3, /*range_length=*/7,
                                    /*allocator=*/nullptr, &value, &bytes_read)
                  .IsCorruption());
  value.reset();
  ASSERT_OK(GetFromRelocationFile(*reader, read_options, second_index,
                                  /*range_offset=*/0, kWholeBlobLength,
                                  /*allocator=*/nullptr, &value, &bytes_read));
  EXPECT_EQ(value->data(), second_value);
  EXPECT_EQ(bytes_read, compressed_second.size() + kSimpleGen2BlobTrailerSize);

  value.reset();
  EXPECT_TRUE(GetFromRelocationFile(
                  *reader, read_options, first_index,
                  /*range_offset=*/first_value.size(),
                  /*range_length=*/std::numeric_limits<size_t>::max() - 1,
                  /*allocator=*/nullptr, &value, &bytes_read)
                  .IsInvalidArgument());

  const BlobIndex unsupported_index =
      make_index(first_origin, 10, first_value.size(), kFirstCustomCompression);
  EXPECT_TRUE(GetFromRelocationFile(*reader, read_options, unsupported_index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value, &bytes_read)
                  .IsCorruption());
  const BlobIndex oversized_index = make_index(
      first_origin, 10, kMaxSimpleGen2BlobPayloadSize + 1, kNoCompression);
  EXPECT_TRUE(GetFromRelocationFile(*reader, read_options, oversized_index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value, &bytes_read)
                  .IsCorruption());

  std::array<SameFileBlobStandaloneRead, 3> invalid_outputs;
  std::array<Status, 3> invalid_statuses;
  std::array<RelocationBlobReadRequest, 3> invalid_requests{
      MakeRelocationRequest(&first_index, first_value.size(),
                            std::numeric_limits<size_t>::max() - 1,
                            &invalid_statuses[0], &invalid_outputs[0]),
      MakeRelocationRequest(&unsupported_index, 0, kWholeBlobLength,
                            &invalid_statuses[1], &invalid_outputs[1]),
      MakeRelocationRequest(&oversized_index, 0, kWholeBlobLength,
                            &invalid_statuses[2], &invalid_outputs[2])};
  bytes_read = std::numeric_limits<uint64_t>::max();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     invalid_requests.size(),
                                     invalid_requests.data(), &bytes_read);
  EXPECT_TRUE(invalid_statuses[0].IsInvalidArgument());
  EXPECT_TRUE(invalid_statuses[1].IsCorruption());
  EXPECT_TRUE(invalid_statuses[2].IsCorruption());
  EXPECT_EQ(bytes_read, 0U);

  std::array<SameFileBlobStandaloneRead, 3> outputs;
  std::array<Status, 3> statuses;
  std::array<RelocationBlobReadRequest, 3> requests;
  const std::array<const BlobIndex*, 3> indexes{&third_index, &first_index,
                                                &second_index};
  for (size_t i = 0; i < requests.size(); ++i) {
    requests[i].blob_index = indexes[i];
    requests[i].status = &statuses[i];
    requests[i].output = &outputs[i];
  }
  std::atomic<size_t> relocation_multiread_calls{0};
  std::atomic<size_t> relocation_multiread_requests{0};
  SyncPoint::GetInstance()->SetCallBack(
      "MultiReadGen2:Requests", [&](void* arg) {
        const std::vector<FSReadRequest>* const aligned_reqs =
            static_cast<std::vector<FSReadRequest>*>(arg);
        ++relocation_multiread_calls;
        relocation_multiread_requests += aligned_reqs->size();
      });
  SyncPoint::GetInstance()->EnableProcessing();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     requests.size(), requests.data(),
                                     &bytes_read);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_OK(statuses[2]);
  EXPECT_EQ(outputs[0].contents->data(), third_value);
  EXPECT_EQ(outputs[1].contents->data(), first_value);
  EXPECT_EQ(outputs[2].contents->data(), second_value);
  EXPECT_EQ(bytes_read, directory.total_record_bytes());
  EXPECT_EQ(relocation_multiread_calls.load(), 1U);
  EXPECT_EQ(relocation_multiread_requests.load(), requests.size());

  std::array<SameFileBlobStandaloneRead, 2> duplicate_outputs;
  std::array<Status, 2> duplicate_statuses;
  std::array<RelocationBlobReadRequest, 2> duplicate_requests{
      MakeRelocationRequest(&first_index, 0, kWholeBlobLength,
                            &duplicate_statuses[0], &duplicate_outputs[0]),
      MakeRelocationRequest(&first_index, 0, kWholeBlobLength,
                            &duplicate_statuses[1], &duplicate_outputs[1])};
  std::atomic<size_t> duplicate_multiread_calls{0};
  ExpectSortedNonOverlappingReads("MultiReadGen2:Requests",
                                  &duplicate_multiread_calls);
  SyncPoint::GetInstance()->EnableProcessing();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     duplicate_requests.size(),
                                     duplicate_requests.data(), &bytes_read);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(duplicate_statuses[0]);
  ASSERT_OK(duplicate_statuses[1]);
  EXPECT_EQ(duplicate_outputs[0].contents->data(), first_value);
  EXPECT_EQ(duplicate_outputs[1].contents->data(), first_value);
  // An exact duplicate shares one file read, but each request counts its own
  // bytes.
  EXPECT_EQ(duplicate_multiread_calls.load(), 1U);
  EXPECT_EQ(bytes_read, 2 * (first_value.size() + kSimpleGen2BlobTrailerSize));

  std::array<SameFileBlobStandaloneRead, 2> overlapping_outputs;
  std::array<Status, 2> overlapping_statuses;
  std::array<RelocationBlobReadRequest, 2> overlapping_requests{
      MakeRelocationRequest(&first_index, 0, 5, &overlapping_statuses[0],
                            &overlapping_outputs[0]),
      MakeRelocationRequest(&first_index, 3, 5, &overlapping_statuses[1],
                            &overlapping_outputs[1])};
  std::atomic<size_t> overlapping_read_calls{0};
  ExpectSortedNonOverlappingReads("MultiReadGen2:Requests",
                                  &overlapping_read_calls);
  SyncPoint::GetInstance()->EnableProcessing();
  reader->relocation()->MultiGetBlob(read_options, /*allocator=*/nullptr,
                                     overlapping_requests.size(),
                                     overlapping_requests.data(), &bytes_read);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(overlapping_statuses[0]);
  ASSERT_OK(overlapping_statuses[1]);
  EXPECT_EQ(overlapping_outputs[0].contents->data(),
            Slice(first_value.data(), 5));
  EXPECT_EQ(overlapping_outputs[1].contents->data(),
            Slice(first_value.data() + 3, 5));
  // The two ranges overlap, so they are merged into one file read.
  EXPECT_EQ(overlapping_read_calls.load(), 1U);

  for (SameFileBlobStandaloneRead& overlapping_output : overlapping_outputs) {
    overlapping_output.contents.reset();
  }
  overlapping_statuses = {};
  // The overlapping ranges share one file read, so a deadline that has passed
  // before the read fails both of them, and no read is issued.
  ReadOptions deadline_options(read_options);
  deadline_options.deadline =
      std::chrono::microseconds(mock_env_->NowMicros() + 1000);
  EmulatedSystemClock* const mock_clock =
      static_cast_with_check<EmulatedSystemClock>(
          mock_env_->GetSystemClock().get());
  mock_clock->MockSleepForMicroseconds(2000);
  std::atomic<size_t> deadline_multiread_calls{0};
  SyncPoint::GetInstance()->SetCallBack(
      "MultiReadGen2:Requests",
      [&](void* /*arg*/) { ++deadline_multiread_calls; });
  SyncPoint::GetInstance()->EnableProcessing();
  reader->relocation()->MultiGetBlob(deadline_options, /*allocator=*/nullptr,
                                     overlapping_requests.size(),
                                     overlapping_requests.data(), &bytes_read);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  for (size_t i = 0; i < overlapping_statuses.size(); ++i) {
    SCOPED_TRACE("request " + std::to_string(i));
    EXPECT_EQ(overlapping_statuses[i].code(), Status::kTimedOut)
        << overlapping_statuses[i].ToString();
    EXPECT_EQ(overlapping_outputs[i].contents, nullptr);
  }
  EXPECT_EQ(deadline_multiread_calls.load(), 0U);

  const BlobIndex missing = make_index(/*origin=*/999, /*original_offset=*/1,
                                       first_value.size(), kNoCompression);
  value.reset();
  EXPECT_TRUE(GetFromRelocationFile(*reader, read_options, missing,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr)
                  .IsCorruption());

  std::shared_ptr<Cache> file_cache = NewLRUCache(1024);
  FileOptions file_options;
  const std::string db_id = "relocation-test-db";
  const std::string db_session_id = "relocation-test-session";
  BlobFileCache blob_file_cache(
      file_cache.get(), &immutable_options, &file_options, column_family_id,
      /*blob_file_read_hist=*/nullptr, /*io_tracer=*/nullptr, db_session_id,
      /*block_cache_tracer=*/nullptr);
  BlobSource blob_source(immutable_options, mutable_cf_options, db_id,
                         db_session_id, &blob_file_cache);
  {
    // A duplicate in a BlobSource batch shares one file read, but each request
    // counts its own bytes.
    ReadOptions no_fill = read_options;
    no_fill.fill_cache = false;
    std::array<PinnableSlice, 2> dup_values;
    std::array<Status, 2> dup_statuses;
    std::array<IndirectBlobReadRequest, 2> dup_requests;
    for (size_t i = 0; i < dup_requests.size(); ++i) {
      dup_requests[i].user_key = "unused";
      dup_requests[i].blob_index = &first_index;
      dup_requests[i].result = &dup_values[i];
      dup_requests[i].status = &dup_statuses[i];
    }
    blob_source.MultiGetIndirectBlobFromOneFile(
        no_fill, physical_file, mutable_cf_options, dup_requests.size(),
        dup_requests.data(), &bytes_read);
    ASSERT_OK(dup_statuses[0]);
    ASSERT_OK(dup_statuses[1]);
    EXPECT_EQ(dup_values[0], first_value);
    EXPECT_EQ(dup_values[1], first_value);
    EXPECT_EQ(bytes_read,
              2 * (first_value.size() + kSimpleGen2BlobTrailerSize));
  }
  std::array<PinnableSlice, 3> source_values;
  std::array<Status, 3> source_statuses;
  std::array<IndirectBlobReadRequest, 3> source_requests;
  const std::array<const BlobIndex*, 3> source_indexes{
      &second_index, &third_index, &first_index};
  for (size_t i = 0; i < source_requests.size(); ++i) {
    source_requests[i].user_key = "unused";
    source_requests[i].blob_index = source_indexes[i];
    source_requests[i].result = &source_values[i];
    source_requests[i].status = &source_statuses[i];
  }
  blob_source.MultiGetIndirectBlobFromOneFile(
      read_options, physical_file, mutable_cf_options, source_requests.size(),
      source_requests.data(), &bytes_read);
  ASSERT_OK(source_statuses[0]);
  ASSERT_OK(source_statuses[1]);
  ASSERT_OK(source_statuses[2]);
  EXPECT_EQ(source_values[0], second_value);
  EXPECT_EQ(source_values[1], third_value);
  EXPECT_EQ(source_values[2], first_value);
  EXPECT_EQ(bytes_read, directory.total_record_bytes());

  {
    // A cache without a session id cannot open relocation files.
    BlobFileCache no_session_cache(
        file_cache.get(), &immutable_options, &file_options, column_family_id,
        /*blob_file_read_hist=*/nullptr, /*io_tracer=*/nullptr,
        /*db_session_id=*/"", /*block_cache_tracer=*/nullptr);
    // BlobFileCache::Evict() is for normal blob files only.
    TableCache::Evict(file_cache.get(), relocation_file_number);
    CacheHandleGuard<BlobFileReader> invalid_cached_reader;
    EXPECT_TRUE(no_session_cache
                    .GetRelocationFileReader(read_options, physical_file,
                                             mutable_cf_options,
                                             &invalid_cached_reader)
                    .IsNotSupported());
  }

  for (PinnableSlice& source_value : source_values) {
    source_value.Reset();
  }
  read_options.read_tier = kBlockCacheTier;
  BlobPhysicalFile unopened_file = physical_file;
  unopened_file.open_info.file_number = 999;
  unopened_file.directory_digest ^= 1;
  blob_source.MultiGetIndirectBlobFromOneFile(
      read_options, unopened_file, mutable_cf_options, source_requests.size(),
      source_requests.data(), &bytes_read);
  ASSERT_OK(source_statuses[0]);
  ASSERT_OK(source_statuses[1]);
  ASSERT_OK(source_statuses[2]);
  EXPECT_EQ(source_values[0], second_value);
  EXPECT_EQ(source_values[1], third_value);
  EXPECT_EQ(source_values[2], first_value);
  EXPECT_EQ(bytes_read, 0U);
}

namespace {

// Returns a stale path-level size for one target blob file while leaving the
// opened file handle untouched. This lets the test verify
// BlobFileReader::Create prefers the opened handle's size when the path stat
// lags behind.
class StalePathSizeFileSystem : public FileSystemWrapper {
 public:
  static const char* kClassName() { return "StalePathSizeFileSystem"; }

  StalePathSizeFileSystem(const std::shared_ptr<FileSystem>& target,
                          std::string stale_path)
      : FileSystemWrapper(target), stale_path_(std::move(stale_path)) {}

  const char* Name() const override { return kClassName(); }

  IOStatus GetFileSize(const std::string& fname, const IOOptions& options,
                       uint64_t* file_size, IODebugContext* dbg) override {
    if (fname == stale_path_) {
      *file_size = 0;
      return IOStatus::OK();
    }
    return FileSystemWrapper::GetFileSize(fname, options, file_size, dbg);
  }

 private:
  const std::string stale_path_;
};

// Makes opened blob file handles fail GetFileSize() with a hard error so the
// reader path can verify that such errors are propagated directly.
class FailingOpenFileSizeRandomAccessFile
    : public FSRandomAccessFileOwnerWrapper {
 public:
  explicit FailingOpenFileSizeRandomAccessFile(
      std::unique_ptr<FSRandomAccessFile>&& target)
      : FSRandomAccessFileOwnerWrapper(std::move(target)) {}

  IOStatus GetFileSize(uint64_t* /*result*/) override {
    return IOStatus::IOError("open file size failed");
  }
};

// Makes opened blob file handles report GetFileSize() as unsupported so the
// reader path exercises its path-level fallback logic.
class NotSupportedOpenFileSizeRandomAccessFile
    : public FSRandomAccessFileOwnerWrapper {
 public:
  explicit NotSupportedOpenFileSizeRandomAccessFile(
      std::unique_ptr<FSRandomAccessFile>&& target)
      : FSRandomAccessFileOwnerWrapper(std::move(target)) {}

  IOStatus GetFileSize(uint64_t* /*result*/) override {
    return IOStatus::NotSupported("open file size not supported");
  }
};

class OpenFileSizeFileSystem : public FileSystemWrapper {
 public:
  OpenFileSizeFileSystem(const std::shared_ptr<FileSystem>& target,
                         std::string target_path)
      : FileSystemWrapper(target), target_path_(std::move(target_path)) {}

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& options,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    std::unique_ptr<FSRandomAccessFile> file;
    IOStatus s =
        FileSystemWrapper::NewRandomAccessFile(fname, options, &file, dbg);
    if (!s.ok()) {
      return IOStatus(std::move(s));
    }
    if (fname == target_path_) {
      *result = WrapTargetFile(std::move(file));
    } else {
      *result = std::move(file);
    }
    return IOStatus::OK();
  }

 protected:
  virtual std::unique_ptr<FSRandomAccessFile> WrapTargetFile(
      std::unique_ptr<FSRandomAccessFile>&& file) = 0;

 private:
  const std::string target_path_;
};

// Wraps the target blob file in FailingOpenFileSizeRandomAccessFile while
// leaving all other files alone.
class FailingOpenFileSizeFileSystem : public OpenFileSizeFileSystem {
 public:
  static const char* kClassName() { return "FailingOpenFileSizeFileSystem"; }

  FailingOpenFileSizeFileSystem(const std::shared_ptr<FileSystem>& target,
                                std::string target_path)
      : OpenFileSizeFileSystem(target, std::move(target_path)) {}

  const char* Name() const override { return kClassName(); }

 private:
  std::unique_ptr<FSRandomAccessFile> WrapTargetFile(
      std::unique_ptr<FSRandomAccessFile>&& file) override {
    return std::unique_ptr<FSRandomAccessFile>(
        new FailingOpenFileSizeRandomAccessFile(std::move(file)));
  }
};

// Wraps the target blob file in NotSupportedOpenFileSizeRandomAccessFile while
// leaving all other files alone.
class NotSupportedOpenFileSizeFileSystem : public OpenFileSizeFileSystem {
 public:
  static const char* kClassName() {
    return "NotSupportedOpenFileSizeFileSystem";
  }

  NotSupportedOpenFileSizeFileSystem(const std::shared_ptr<FileSystem>& target,
                                     std::string target_path)
      : OpenFileSizeFileSystem(target, std::move(target_path)) {}

  const char* Name() const override { return kClassName(); }

 private:
  std::unique_ptr<FSRandomAccessFile> WrapTargetFile(
      std::unique_ptr<FSRandomAccessFile>&& file) override {
    return std::unique_ptr<FSRandomAccessFile>(
        new NotSupportedOpenFileSizeRandomAccessFile(std::move(file)));
  }
};

// Records the size of every read from the target blob file in `*read_sizes`,
// so a test can check how a reader splits its reads.
class ReadSizeRecordingFileSystem : public OpenFileSizeFileSystem {
 public:
  static const char* kClassName() { return "ReadSizeRecordingFileSystem"; }

  ReadSizeRecordingFileSystem(const std::shared_ptr<FileSystem>& target,
                              std::string target_path,
                              std::vector<size_t>* read_sizes)
      : OpenFileSizeFileSystem(target, std::move(target_path)),
        read_sizes_(read_sizes) {}

  const char* Name() const override { return kClassName(); }

 private:
  class RecordingFile : public FSRandomAccessFileOwnerWrapper {
   public:
    RecordingFile(std::unique_ptr<FSRandomAccessFile>&& target,
                  std::vector<size_t>* read_sizes)
        : FSRandomAccessFileOwnerWrapper(std::move(target)),
          read_sizes_(read_sizes) {}

    IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                  Slice* result, char* scratch,
                  IODebugContext* dbg) const override {
      read_sizes_->push_back(n);
      return FSRandomAccessFileOwnerWrapper::Read(offset, n, options, result,
                                                  scratch, dbg);
    }

   private:
    std::vector<size_t>* const read_sizes_;
  };

  std::unique_ptr<FSRandomAccessFile> WrapTargetFile(
      std::unique_ptr<FSRandomAccessFile>&& file) override {
    return std::make_unique<RecordingFile>(std::move(file), read_sizes_);
  }

  std::vector<size_t>* const read_sizes_;
};

// Forces the target blob file onto the NotSupported open-handle-size branch and
// then fails the fallback path-level GetFileSize() call.
class FailingFallbackPathSizeFileSystem
    : public NotSupportedOpenFileSizeFileSystem {
 public:
  static const char* kClassName() {
    return "FailingFallbackPathSizeFileSystem";
  }

  FailingFallbackPathSizeFileSystem(const std::shared_ptr<FileSystem>& target,
                                    std::string target_path)
      : NotSupportedOpenFileSizeFileSystem(target, target_path),
        target_path_(std::move(target_path)) {}

  const char* Name() const override { return kClassName(); }

  IOStatus GetFileSize(const std::string& fname, const IOOptions& options,
                       uint64_t* file_size, IODebugContext* dbg) override {
    if (fname == target_path_) {
      return IOStatus::IOError("fallback path size failed");
    }
    return FileSystemWrapper::GetFileSize(fname, options, file_size, dbg);
  }

 private:
  const std::string target_path_;
};

}  // namespace

TEST_F(BlobFileReaderTest, CreateReaderAndGetBlob) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_CreateReaderAndGetBlob"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr size_t num_blobs = 3;
  const std::vector<std::string> key_strs = {"key1", "key2", "key3"};
  const std::vector<std::string> blob_strs = {"blob1", "blob2", "blob3"};

  const std::vector<Slice> keys = {key_strs[0], key_strs[1], key_strs[2]};
  const std::vector<Slice> blobs = {blob_strs[0], blob_strs[1], blob_strs[2]};

  std::vector<uint64_t> blob_offsets(keys.size());
  std::vector<uint64_t> blob_sizes(keys.size());

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, keys, blobs, kNoCompression,
                blob_offsets, blob_sizes);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;

  ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader));

  // Make sure the blob can be retrieved with and without checksum verification
  read_options.verify_checksums = false;

  constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
  constexpr MemoryAllocator* allocator = nullptr;

  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_OK(reader->GetBlob(read_options, keys[0], blob_offsets[0],
                              blob_sizes[0], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read));
    ASSERT_NE(value, nullptr);
    ASSERT_EQ(value->data(), blobs[0]);
    ASSERT_EQ(bytes_read, blob_sizes[0]);

    // MultiGetBlob
    bytes_read = 0;
    size_t total_size = 0;

    std::array<Status, num_blobs> statuses_buf;
    std::array<BlobReadRequest, num_blobs> requests_buf;
    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>
        blob_reqs;

    for (size_t i = 0; i < num_blobs; ++i) {
      requests_buf[i] =
          BlobReadRequest(keys[i], blob_offsets[i], blob_sizes[i],
                          kNoCompression, nullptr, &statuses_buf[i]);
      blob_reqs.emplace_back(&requests_buf[i], std::unique_ptr<BlobContents>());
    }

    reader->MultiGetBlob(read_options, allocator, blob_reqs, &bytes_read);

    for (size_t i = 0; i < num_blobs; ++i) {
      const auto& result = blob_reqs[i].second;

      ASSERT_OK(statuses_buf[i]);
      ASSERT_NE(result, nullptr);
      ASSERT_EQ(result->data(), blobs[i]);
      total_size += blob_sizes[i];
    }
    ASSERT_EQ(bytes_read, total_size);

    bytes_read = 0;
    Status stored_status;
    StoredNormalBlobReadRequest stored_request;
    stored_request.offset = blob_offsets[0];
    stored_request.stored_value_size = blob_sizes[0];
    stored_request.user_key_size = keys[0].size();
    stored_request.compression = kNoCompression;
    stored_request.status = &stored_status;
    CoalescedReadBuffers buffers;
    reader->MultiGetStoredBlobsForRelocation(
        read_options, /*coalesce_bytes=*/0, 1, &stored_request,
        /*max_stored_value_size=*/1 << 20, &buffers, &bytes_read);
    ASSERT_OK(stored_status);
    EXPECT_EQ(bytes_read, blob_sizes[0]);
  }

  read_options.verify_checksums = true;

  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_OK(reader->GetBlob(read_options, keys[1], blob_offsets[1],
                              blob_sizes[1], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read));
    ASSERT_NE(value, nullptr);
    ASSERT_EQ(value->data(), blobs[1]);

    const uint64_t key_size = keys[1].size();
    ASSERT_EQ(bytes_read,
              BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size) +
                  blob_sizes[1]);
  }

  // Invalid offset (too close to start of file)
  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, keys[0], blob_offsets[0] - 1,
                              blob_sizes[0], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);
  }

  // Invalid offset (too close to end of file)
  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, keys[2], blob_offsets[2] + 1,
                              blob_sizes[2], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);
  }

  // Incorrect compression type
  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, keys[0], blob_offsets[0],
                              blob_sizes[0], kZSTD, prefetch_buffer, allocator,
                              &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);
  }

  // Incorrect key size
  {
    constexpr char shorter_key[] = "k";
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, shorter_key,
                              blob_offsets[0] -
                                  (keys[0].size() - sizeof(shorter_key) + 1),
                              blob_sizes[0], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);

    // MultiGetBlob
    autovector<std::reference_wrapper<const Slice>> key_refs;
    for (const auto& key_ref : keys) {
      key_refs.emplace_back(std::cref(key_ref));
    }
    Slice shorter_key_slice(shorter_key, sizeof(shorter_key) - 1);
    key_refs[1] = std::cref(shorter_key_slice);

    autovector<uint64_t> offsets{
        blob_offsets[0],
        blob_offsets[1] - (keys[1].size() - key_refs[1].get().size()),
        blob_offsets[2]};

    std::array<Status, num_blobs> statuses_buf;
    std::array<BlobReadRequest, num_blobs> requests_buf;
    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>
        blob_reqs;

    for (size_t i = 0; i < num_blobs; ++i) {
      requests_buf[i] =
          BlobReadRequest(key_refs[i], offsets[i], blob_sizes[i],
                          kNoCompression, nullptr, &statuses_buf[i]);
      blob_reqs.emplace_back(&requests_buf[i], std::unique_ptr<BlobContents>());
    }

    reader->MultiGetBlob(read_options, allocator, blob_reqs, &bytes_read);

    for (size_t i = 0; i < num_blobs; ++i) {
      if (i == 1) {
        ASSERT_TRUE(statuses_buf[i].IsCorruption());
      } else {
        ASSERT_OK(statuses_buf[i]);
      }
    }
  }

  // Incorrect key
  {
    constexpr char incorrect_key[] = "foo1";
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, incorrect_key, blob_offsets[0],
                              blob_sizes[0], kNoCompression, prefetch_buffer,
                              allocator, &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);

    // MultiGetBlob
    autovector<std::reference_wrapper<const Slice>> key_refs;
    for (const auto& key_ref : keys) {
      key_refs.emplace_back(std::cref(key_ref));
    }
    Slice wrong_key_slice(incorrect_key, sizeof(incorrect_key) - 1);
    key_refs[2] = std::cref(wrong_key_slice);

    std::array<Status, num_blobs> statuses_buf;
    std::array<BlobReadRequest, num_blobs> requests_buf;
    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>
        blob_reqs;

    for (size_t i = 0; i < num_blobs; ++i) {
      requests_buf[i] =
          BlobReadRequest(key_refs[i], blob_offsets[i], blob_sizes[i],
                          kNoCompression, nullptr, &statuses_buf[i]);
      blob_reqs.emplace_back(&requests_buf[i], std::unique_ptr<BlobContents>());
    }

    reader->MultiGetBlob(read_options, allocator, blob_reqs, &bytes_read);

    for (size_t i = 0; i < num_blobs; ++i) {
      if (i == num_blobs - 1) {
        ASSERT_TRUE(statuses_buf[i].IsCorruption());
      } else {
        ASSERT_OK(statuses_buf[i]);
      }
    }
  }

  // Incorrect value size
  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(read_options, keys[1], blob_offsets[1],
                              blob_sizes[1] + 1, kNoCompression,
                              prefetch_buffer, allocator, &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);

    // MultiGetBlob
    autovector<std::reference_wrapper<const Slice>> key_refs;
    for (const auto& key_ref : keys) {
      key_refs.emplace_back(std::cref(key_ref));
    }

    std::array<Status, num_blobs> statuses_buf;
    std::array<BlobReadRequest, num_blobs> requests_buf;

    requests_buf[0] =
        BlobReadRequest(key_refs[0], blob_offsets[0], blob_sizes[0],
                        kNoCompression, nullptr, statuses_buf.data());
    requests_buf[1] =
        BlobReadRequest(key_refs[1], blob_offsets[1], blob_sizes[1] + 1,
                        kNoCompression, nullptr, &statuses_buf[1]);
    requests_buf[2] =
        BlobReadRequest(key_refs[2], blob_offsets[2], blob_sizes[2],
                        kNoCompression, nullptr, &statuses_buf[2]);

    autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>
        blob_reqs;

    for (size_t i = 0; i < num_blobs; ++i) {
      blob_reqs.emplace_back(&requests_buf[i], std::unique_ptr<BlobContents>());
    }

    reader->MultiGetBlob(read_options, allocator, blob_reqs, &bytes_read);

    for (size_t i = 0; i < num_blobs; ++i) {
      if (i != 1) {
        ASSERT_OK(statuses_buf[i]);
      } else {
        ASSERT_TRUE(statuses_buf[i].IsCorruption());
      }
    }
  }
}

TEST_F(BlobFileReaderTest,
       MultiGetStoredBlobsForRelocationPreservesCompressedBytes) {
  if (!CompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD is required for this test");
    return;
  }
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(
          mock_env_.get(),
          "BlobFileReaderTest_MultiGetStoredBlobsForRelocation"),
      0);
  options.enable_blob_files = true;
  const ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t blob_file_number = 1;
  constexpr ExpirationRange expiration_range;
  const std::array<std::string, 3> key_strings{{"key1", "key2", "key3"}};
  const std::array<std::string, 3> blob_strings{
      {std::string(4096, 'a'), std::string(4096, 'b'), std::string(4096, 'c')}};
  const std::vector<Slice> keys{key_strings[0], key_strings[1], key_strings[2]};
  const std::vector<Slice> blobs{blob_strings[0], blob_strings[1],
                                 blob_strings[2]};
  std::vector<uint64_t> blob_offsets(keys.size());
  std::vector<uint64_t> blob_sizes(keys.size());
  WriteBlobFile(immutable_options, column_family_id,
                /*has_ttl=*/false, expiration_range, expiration_range,
                blob_file_number, keys, blobs, kZSTD, blob_offsets, blob_sizes);

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader));

  // Read the raw file to get the stored (compressed) bytes of each value.
  std::string file_contents;
  ASSERT_OK(ReadFileToString(
      mock_env_.get(),
      BlobFileName(immutable_options.cf_paths.front().path, blob_file_number),
      &file_contents));

  std::array<Slice, 3> stored_payloads;
  std::array<Status, 3> statuses;
  std::array<StoredNormalBlobReadRequest, 3> requests;
  for (size_t i = 0; i < requests.size(); ++i) {
    requests[i] =
        MakeStoredNormalRequest(blob_offsets[i], blob_sizes[i], keys[i].size(),
                                kZSTD, &stored_payloads[i], &statuses[i]);
  }
  // A stored size that does not match the record fails only that request.
  --requests.back().stored_value_size;

  uint64_t bytes_read = 0;
  CoalescedReadBuffers buffers;
  reader->MultiGetStoredBlobsForRelocation(
      read_options, /*coalesce_bytes=*/0, requests.size(), requests.data(),
      /*max_stored_value_size=*/1 << 20, &buffers, &bytes_read);
  ASSERT_OK(statuses[0]);
  ASSERT_OK(statuses[1]);
  ASSERT_TRUE(statuses[2].IsCorruption());
  EXPECT_TRUE(requests[2].metadata_mismatch);
  EXPECT_EQ(stored_payloads[0].size(), blob_sizes[0]);
  EXPECT_EQ(stored_payloads[1].size(), blob_sizes[1]);
  EXPECT_TRUE(stored_payloads[2].empty());
  EXPECT_NE(stored_payloads[0], blob_strings[0]);
  EXPECT_EQ(stored_payloads[0],
            file_contents.substr(blob_offsets[0], blob_sizes[0]));
  EXPECT_EQ(bytes_read, blob_sizes[0] + blob_sizes[1]);
  ++requests.back().stored_value_size;

  // Each read covers a whole record (header, key and value), and the records
  // of a blob file follow each other with no gap. So any coalesce_bytes above
  // 0 reads the three records in one read. With coalesce_bytes 0, each record
  // takes its own read. The returned bytes are the same in each case.
  SetPerfLevel(PerfLevel::kEnableCount);
  for (const auto& [coalesce_bytes, expected_reads] :
       std::vector<std::pair<uint64_t, uint64_t>>{{0, 3}, {1, 1}, {4096, 1}}) {
    SCOPED_TRACE(coalesce_bytes);
    get_perf_context()->Reset();
    CoalescedReadBuffers coalesced_buffers;
    reader->MultiGetStoredBlobsForRelocation(
        read_options, coalesce_bytes, requests.size(), requests.data(),
        /*max_stored_value_size=*/1 << 20, &coalesced_buffers, &bytes_read);
    EXPECT_EQ(get_perf_context()->blob_read_count, expected_reads);
    for (size_t i = 0; i < requests.size(); ++i) {
      ASSERT_OK(statuses[i]);
      EXPECT_EQ(stored_payloads[i],
                file_contents.substr(blob_offsets[i], blob_sizes[i]));
    }
  }
  // One read is at most max_stored_value_size bytes. Here that is the size of
  // the first two values without their record headers and keys, so each
  // record takes its own read.
  get_perf_context()->Reset();
  CoalescedReadBuffers bounded_buffers;
  reader->MultiGetStoredBlobsForRelocation(
      read_options, /*coalesce_bytes=*/4096, requests.size(), requests.data(),
      /*max_stored_value_size=*/blob_sizes[0] + blob_sizes[1], &bounded_buffers,
      &bytes_read);
  EXPECT_EQ(get_perf_context()->blob_read_count, 3U);
  SetPerfLevel(PerfLevel::kDisable);

  for (Slice& payload : stored_payloads) {
    payload.clear();
  }
  requests[1].stored_payload = nullptr;
  bytes_read = 0;
  CoalescedReadBuffers validate_buffers;
  reader->MultiGetStoredBlobsForRelocation(
      read_options, /*coalesce_bytes=*/0, requests.size(), requests.data(),
      /*max_stored_value_size=*/1 << 20, &validate_buffers, &bytes_read);
  for (const Status& status : statuses) {
    ASSERT_OK(status);
  }
  EXPECT_FALSE(stored_payloads[0].empty());
  EXPECT_TRUE(stored_payloads[1].empty());
  EXPECT_FALSE(stored_payloads[2].empty());
  EXPECT_EQ(bytes_read, blob_sizes[0] + blob_sizes[1] + blob_sizes[2]);

  requests[1].stored_payload = &stored_payloads[1];
  for (Slice& payload : stored_payloads) {
    payload.clear();
  }
  bytes_read = 0;
  CoalescedReadBuffers limited_buffers;
  reader->MultiGetStoredBlobsForRelocation(
      read_options, /*coalesce_bytes=*/0, requests.size(), requests.data(),
      /*max_stored_value_size=*/1, &limited_buffers, &bytes_read);
  for (size_t i = 0; i < requests.size(); ++i) {
    EXPECT_TRUE(statuses[i].IsMemoryLimit());
    EXPECT_TRUE(stored_payloads[i].empty());
  }
  EXPECT_EQ(bytes_read, 0U);
}

TEST_F(BlobFileReaderTest, StoredRelocationReadDoesNotDecompress) {
  if (!CompressionTypeSupported(kZSTD)) {
    ROCKSDB_GTEST_SKIP("ZSTD is required for this test");
    return;
  }
  Options options;
  options.env = mock_env_.get();
  options.enable_blob_files = true;
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "StoredRelocationRead"), 0);
  const ImmutableOptions immutable_options(options);
  const std::string key = "key";
  const std::string logical(4096, 'x');
  GrowableBuffer compressed;
  std::unique_ptr<Compressor> compressor =
      GetBuiltinV2CompressionManager()->GetCompressor({}, kZSTD);
  ASSERT_OK(LegacyForceBuiltinCompression(*compressor, nullptr, logical,
                                          &compressed));
  uint64_t offset = 0;
  uint64_t size = 0;
  const ExpirationRange expiration_range;
  WriteBlobFile(immutable_options, 0, false, expiration_range, expiration_range,
                1, key, logical, kZSTD, &offset, &size);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(BlobFileReader::Create(immutable_options, ReadOptions(),
                                   FileOptions(), 0, nullptr, 1, nullptr,
                                   &reader));
  size_t decompressions = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "UncompressBlobContentsIfNeeded:TamperWithResult",
      [&](void*) { ++decompressions; });
  SyncPoint::GetInstance()->EnableProcessing();
  auto cleanup = Defer([] {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  Slice stored;
  CoalescedReadBuffers stored_buffers;
  const auto read_stored = [&](uint64_t user_key_size) {
    Status status;
    StoredNormalBlobReadRequest request = MakeStoredNormalRequest(
        offset, size, user_key_size, kZSTD, &stored, &status);
    stored_buffers = CoalescedReadBuffers();
    reader->MultiGetStoredBlobsForRelocation(
        ReadOptions(), /*coalesce_bytes=*/0, 1, &request,
        /*max_stored_value_size=*/size, &stored_buffers,
        /*bytes_read=*/nullptr);
    return status;
  };
  ASSERT_OK(read_stored(key.size()));
  ASSERT_EQ(Slice(stored), Slice(compressed));
  ASSERT_EQ(decompressions, 0U);
  std::string encoded;
  BlobIndex::EncodeUnflattenedIndirectBlob(&encoded,
                                           {.origin_file_number = 1,
                                            .original_value_offset = offset,
                                            .stored_value_size = size,
                                            .compression = kZSTD});
  BlobIndex index;
  ASSERT_OK(index.DecodeFrom(encoded));
  std::string streamed;
  uint32_t value_crc32c = 0;
  bool metadata_mismatch = true;
  ASSERT_OK(reader->StreamStoredBlobForRelocation(
      ReadOptions(), index, key.size(),
      [&](const Slice& chunk) {
        EXPECT_LE(chunk.size(), kBlobRelocationStreamChunkSize);
        streamed.append(chunk.data(), chunk.size());
        return Status::OK();
      },
      &value_crc32c, &metadata_mismatch));
  ASSERT_EQ(streamed, stored);
  EXPECT_EQ(value_crc32c, crc32c::Value(streamed.data(), streamed.size()));
  EXPECT_FALSE(metadata_mismatch);
  ASSERT_EQ(decompressions, 0U);
  // A wrong key size moves the record start, so the header check fails. The
  // value is still not decompressed.
  ASSERT_TRUE(read_stored(key.size() + 1).IsCorruption());
  ASSERT_EQ(decompressions, 0U);
}

TEST_F(BlobFileReaderTest, StoredNormalReadChecksWholeRecord) {
  // When indirect blob GC moves a value out of a normal blob file, it reads
  // the whole blob log record (header, user key and value) and checks it:
  // first the header CRC, then the key size and value size against the
  // reference metadata, then the record's blob CRC (key and value). Both read
  // paths are checked: the batched MultiGetStoredBlobsForRelocation() and the
  // streaming StreamStoredBlobForRelocation(). Example file 1 holds three
  // uncompressed values; the tests read the middle one.
  Options options;
  options.env = mock_env_.get();
  options.enable_blob_files = true;
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "StoredNormalReadChecksRecord"),
      0);
  const ImmutableOptions immutable_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t blob_file_number = 1;
  constexpr ExpirationRange expiration_range;
  const std::array<std::string, 3> key_strings{{"key1", "key22", "key333"}};
  const std::array<std::string, 3> blob_strings{
      {"first-value", std::string(1000, 'b'), "third-value"}};
  const std::vector<Slice> keys{key_strings[0], key_strings[1], key_strings[2]};
  const std::vector<Slice> blobs{blob_strings[0], blob_strings[1],
                                 blob_strings[2]};
  std::vector<uint64_t> blob_offsets(keys.size());
  std::vector<uint64_t> blob_sizes(keys.size());
  WriteBlobFile(immutable_options, column_family_id, /*has_ttl=*/false,
                expiration_range, expiration_range, blob_file_number, keys,
                blobs, kNoCompression, blob_offsets, blob_sizes);
  const std::string path =
      BlobFileName(immutable_options.cf_paths.front().path, blob_file_number);
  std::string contents;
  ASSERT_OK(ReadFileToString(mock_env_.get(), path, &contents));

  // The outcome of reading one value with both read paths.
  struct ReadResult {
    Status batched;
    std::string batched_bytes;
    uint32_t batched_crc32c = 0;
    bool batched_mismatch = false;
    Status streamed;
    std::string streamed_bytes;
    uint32_t streamed_crc32c = 0;
    bool streamed_mismatch = false;
  };
  // Reads value `i` from a new reader of the current file, with the given
  // user key size and stored size.
  const auto read_value = [&](size_t i, uint64_t user_key_size,
                              uint64_t stored_value_size) {
    ReadResult result;
    std::unique_ptr<BlobFileReader> reader;
    result.batched = BlobFileReader::Create(
        immutable_options, ReadOptions(), FileOptions(), column_family_id,
        /*blob_file_read_hist=*/nullptr, blob_file_number,
        /*io_tracer=*/nullptr, &reader);
    if (!result.batched.ok()) {
      result.streamed = result.batched;
      return result;
    }
    Slice payload;
    Status status;
    StoredNormalBlobReadRequest request = MakeStoredNormalRequest(
        blob_offsets[i], stored_value_size, user_key_size, kNoCompression,
        &payload, &status);
    CoalescedReadBuffers buffers;
    reader->MultiGetStoredBlobsForRelocation(
        ReadOptions(), /*coalesce_bytes=*/0, /*num_requests=*/1, &request,
        /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
    result.batched = status;
    result.batched_bytes = payload.ToString();
    result.batched_crc32c = request.value_crc32c;
    result.batched_mismatch = request.metadata_mismatch;

    std::string encoded;
    BlobIndex::EncodeUnflattenedIndirectBlob(
        &encoded, {.origin_file_number = blob_file_number,
                   .original_value_offset = blob_offsets[i],
                   .stored_value_size = stored_value_size,
                   .compression = kNoCompression});
    BlobIndex index;
    result.streamed = index.DecodeFrom(encoded);
    if (result.streamed.ok()) {
      result.streamed = reader->StreamStoredBlobForRelocation(
          ReadOptions(), index, user_key_size,
          [&result](const Slice& chunk) {
            result.streamed_bytes.append(chunk.data(), chunk.size());
            return Status::OK();
          },
          &result.streamed_crc32c, &result.streamed_mismatch);
    }
    return result;
  };
  // Checks that both read paths failed with Corruption whose message has
  // `message`, and that they set metadata_mismatch to `mismatch`.
  const auto expect_corruption = [](const ReadResult& result,
                                    const std::string& message, bool mismatch) {
    for (const auto& [status, metadata_mismatch] :
         {std::make_pair(result.batched, result.batched_mismatch),
          std::make_pair(result.streamed, result.streamed_mismatch)}) {
      EXPECT_TRUE(status.IsCorruption()) << status.ToString();
      EXPECT_NE(status.ToString().find(message), std::string::npos)
          << status.ToString();
      EXPECT_EQ(metadata_mismatch, mismatch);
    }
    EXPECT_TRUE(result.batched_bytes.empty());
  };

  // A good read returns the stored bytes and their CRC32C.
  for (size_t i = 0; i < keys.size(); ++i) {
    SCOPED_TRACE(i);
    const ReadResult result = read_value(i, keys[i].size(), blob_sizes[i]);
    ASSERT_OK(result.batched);
    ASSERT_OK(result.streamed);
    const uint32_t expected_crc32c =
        crc32c::Value(blob_strings[i].data(), blob_strings[i].size());
    EXPECT_EQ(result.batched_bytes, blob_strings[i]);
    EXPECT_EQ(result.streamed_bytes, blob_strings[i]);
    EXPECT_EQ(result.batched_crc32c, expected_crc32c);
    EXPECT_EQ(result.streamed_crc32c, expected_crc32c);
    EXPECT_FALSE(result.batched_mismatch);
    EXPECT_FALSE(result.streamed_mismatch);
  }

  // A stored size that is one byte short keeps the record start, so the
  // header CRC passes, but the value size in the header is not the one the
  // metadata gives: a metadata mismatch. No value byte reaches the consumer.
  {
    const ReadResult result = read_value(1, keys[1].size(), blob_sizes[1] - 1);
    expect_corruption(result, "does not match the blob record",
                      /*mismatch=*/true);
    EXPECT_TRUE(result.streamed_bytes.empty());
  }

  // A user key size that is one byte too large moves the record start one byte
  // earlier, so the header CRC check fails first. That is a damaged record,
  // not a metadata mismatch.
  {
    const ReadResult result = read_value(1, keys[1].size() + 1, blob_sizes[1]);
    expect_corruption(result, "", /*mismatch=*/false);
    EXPECT_TRUE(result.streamed_bytes.empty());
  }

  // A damaged value byte fails the record's blob CRC. The other values still
  // read.
  {
    std::string damaged = contents;
    damaged[blob_offsets[1] + 10] ^= 1;
    ASSERT_OK(WriteStringToFile(mock_env_.get(), damaged, path));
    expect_corruption(read_value(1, keys[1].size(), blob_sizes[1]),
                      "Blob CRC mismatch while relocating blob",
                      /*mismatch=*/false);
    for (const size_t i : {0, 2}) {
      SCOPED_TRACE(i);
      const ReadResult other = read_value(i, keys[i].size(), blob_sizes[i]);
      ASSERT_OK(other.batched);
      ASSERT_OK(other.streamed);
    }
  }

  // A damaged byte in the key size field of the record header fails the
  // header CRC before the sizes are compared, so it is not a metadata
  // mismatch. The record starts BlobLogRecord::kHeaderSize (32 bytes) plus
  // the key size before the value.
  {
    std::string damaged = contents;
    const uint64_t record_offset =
        blob_offsets[1] - BlobLogRecord::kHeaderSize - keys[1].size();
    damaged[record_offset] ^= 1;
    ASSERT_OK(WriteStringToFile(mock_env_.get(), damaged, path));
    const ReadResult result = read_value(1, keys[1].size(), blob_sizes[1]);
    expect_corruption(result, "", /*mismatch=*/false);
    EXPECT_TRUE(result.streamed_bytes.empty());
  }
  ASSERT_OK(WriteStringToFile(mock_env_.get(), contents, path));
}

TEST_F(BlobFileReaderTest, StoredNormalStreamReadsLargeKeyInChunks) {
  // StreamStoredBlobForRelocation() reads the record header and the user key
  // before the value. A user key can be larger than one chunk
  // (kBlobRelocationStreamChunkSize, 256 KB). No read may be larger than a
  // chunk, and every key byte must still count in the record's blob CRC. A
  // small key must take only one read together with the header.
  Options options;
  options.env = mock_env_.get();
  options.enable_blob_files = true;
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "StoredNormalStreamLargeKey"), 0);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t blob_file_number = 1;
  constexpr ExpirationRange expiration_range;
  constexpr size_t kChunk = kBlobRelocationStreamChunkSize;
  constexpr size_t kHeader = BlobLogRecord::kHeaderSize;
  // Example keys: a small one, one that fills the first read exactly, one with
  // a single byte in the second read, and one that needs three reads.
  const std::vector<std::string> key_strings{
      "small", std::string(kChunk - kHeader, 'k'),
      std::string(kChunk - kHeader + 1, 'k'), std::string(2 * kChunk + 7, 'k')};
  const std::vector<size_t> expected_key_reads{1, 1, 2, 3};
  const std::string value(1000, 'v');
  const std::vector<Slice> keys(key_strings.begin(), key_strings.end());
  const std::vector<Slice> values(keys.size(), Slice(value));
  std::vector<uint64_t> offsets(keys.size());
  std::vector<uint64_t> sizes(keys.size());
  WriteBlobFile(ImmutableOptions(options), column_family_id, /*has_ttl=*/false,
                expiration_range, expiration_range, blob_file_number, keys,
                values, kNoCompression, offsets, sizes);
  const std::string path =
      BlobFileName(options.cf_paths.front().path, blob_file_number);
  std::string contents;
  ASSERT_OK(ReadFileToString(mock_env_.get(), path, &contents));

  std::vector<size_t> read_sizes;
  const auto recording_fs = std::make_shared<ReadSizeRecordingFileSystem>(
      mock_env_->GetFileSystem(), path, &read_sizes);
  CompositeEnvWrapper recording_env(mock_env_.get(), recording_fs);
  options.env = &recording_env;
  const ImmutableOptions immutable_options(options);
  // Streams value `i` from a new reader of the current file. `read_sizes` then
  // holds the reads of the stream only.
  const auto stream_value = [&](size_t i, std::string* streamed) {
    std::unique_ptr<BlobFileReader> reader;
    Status status = BlobFileReader::Create(
        immutable_options, ReadOptions(), FileOptions(), column_family_id,
        /*blob_file_read_hist=*/nullptr, blob_file_number,
        /*io_tracer=*/nullptr, &reader);
    if (!status.ok()) {
      return status;
    }
    std::string encoded;
    BlobIndex::EncodeUnflattenedIndirectBlob(
        &encoded, {.origin_file_number = blob_file_number,
                   .original_value_offset = offsets[i],
                   .stored_value_size = sizes[i],
                   .compression = kNoCompression});
    BlobIndex index;
    status = index.DecodeFrom(encoded);
    if (!status.ok()) {
      return status;
    }
    read_sizes.clear();
    streamed->clear();
    uint32_t value_crc32c = 0;
    bool metadata_mismatch = false;
    status = reader->StreamStoredBlobForRelocation(
        ReadOptions(), index, keys[i].size(),
        [&](const Slice& chunk) {
          streamed->append(chunk.data(), chunk.size());
          return Status::OK();
        },
        &value_crc32c, &metadata_mismatch);
    EXPECT_FALSE(metadata_mismatch);
    if (status.ok()) {
      EXPECT_EQ(value_crc32c, crc32c::Value(value.data(), value.size()));
    }
    return status;
  };

  std::string streamed;
  for (size_t i = 0; i < keys.size(); ++i) {
    SCOPED_TRACE(i);
    ASSERT_OK(stream_value(i, &streamed));
    EXPECT_EQ(streamed, value);
    // The value takes one more read.
    EXPECT_EQ(read_sizes.size(), expected_key_reads[i] + 1);
    for (const size_t read_size : read_sizes) {
      EXPECT_LE(read_size, kChunk);
    }
  }

  // Damage one byte of the key in each read of the last record: the first read
  // (key byte 0), the second read, and the last key byte.
  const size_t last = keys.size() - 1;
  const uint64_t key_offset = offsets[last] - keys[last].size();
  for (const size_t key_byte :
       {size_t{0}, kChunk - kHeader, kChunk + 5, keys[last].size() - 1}) {
    SCOPED_TRACE(key_byte);
    std::string damaged = contents;
    damaged[key_offset + key_byte] ^= 1;
    ASSERT_OK(WriteStringToFile(mock_env_.get(), damaged, path));
    const Status status = stream_value(last, &streamed);
    EXPECT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_NE(status.ToString().find("Blob CRC mismatch while relocating blob"),
              std::string::npos)
        << status.ToString();
  }
}

namespace {

// A normal blob file for the stored-read tests below. Example file 1 holds
// three uncompressed values with keys of different sizes, so a wrong key size
// moves the record start.
struct StoredNormalTestFile {
  Options options;
  std::unique_ptr<ImmutableOptions> immutable_options;
  std::string path;
  std::array<std::string, 3> keys{{"key1", "key22", "key333"}};
  std::array<std::string, 3> values{
      {"first-value", std::string(1000, 'b'), "third-value"}};
  std::vector<uint64_t> offsets = std::vector<uint64_t>(3);
  std::vector<uint64_t> sizes = std::vector<uint64_t>(3);
  std::string contents;

  static constexpr uint32_t kColumnFamilyId = 1;
  static constexpr uint64_t kFileNumber = 1;

  // Offset of the record of value `i`: the record header
  // (BlobLogRecord::kHeaderSize, 32 bytes) and the key come before the value.
  uint64_t RecordOffset(size_t i) const {
    return offsets[i] - BlobLogRecord::kHeaderSize - keys[i].size();
  }
};

// Writes `file` in `env` under the test directory `name`. With
// `with_statistics`, readers of the file count into options.statistics.
void WriteStoredNormalTestFile(Env* env, const std::string& name,
                               bool with_statistics,
                               StoredNormalTestFile* file) {
  file->options.env = env;
  file->options.enable_blob_files = true;
  file->options.cf_paths.emplace_back(test::PerThreadDBPath(env, name), 0);
  if (with_statistics) {
    file->options.statistics = CreateDBStatistics();
  }
  file->immutable_options = std::make_unique<ImmutableOptions>(file->options);
  const std::vector<Slice> keys{file->keys[0], file->keys[1], file->keys[2]};
  const std::vector<Slice> values{file->values[0], file->values[1],
                                  file->values[2]};
  constexpr ExpirationRange expiration_range;
  WriteBlobFile(*file->immutable_options, StoredNormalTestFile::kColumnFamilyId,
                /*has_ttl=*/false, expiration_range, expiration_range,
                StoredNormalTestFile::kFileNumber, keys, values, kNoCompression,
                file->offsets, file->sizes);
  file->path = BlobFileName(file->immutable_options->cf_paths.front().path,
                            StoredNormalTestFile::kFileNumber);
  ASSERT_OK(ReadFileToString(env, file->path, &file->contents));
}

Status OpenStoredNormalTestFile(const StoredNormalTestFile& file,
                                std::unique_ptr<BlobFileReader>* reader) {
  return BlobFileReader::Create(
      *file.immutable_options, ReadOptions(), FileOptions(),
      StoredNormalTestFile::kColumnFamilyId, /*blob_file_read_hist=*/nullptr,
      StoredNormalTestFile::kFileNumber, /*io_tracer=*/nullptr, reader);
}

// The outcome of StreamStoredNormalValue().
struct StoredStreamResult {
  Status status;
  std::string bytes;
  uint32_t crc32c = 0;
  bool metadata_mismatch = false;
};

// Streams one value of normal blob file `file_number` with
// StreamStoredBlobForRelocation(), as indirect blob GC does.
StoredStreamResult StreamStoredNormalValue(const BlobFileReader& reader,
                                           uint64_t file_number,
                                           uint64_t offset,
                                           uint64_t stored_value_size,
                                           uint64_t user_key_size,
                                           CompressionType compression) {
  StoredStreamResult result;
  std::string encoded;
  BlobIndex::EncodeUnflattenedIndirectBlob(
      &encoded, {.origin_file_number = file_number,
                 .original_value_offset = offset,
                 .stored_value_size = stored_value_size,
                 .compression = compression});
  BlobIndex index;
  result.status = index.DecodeFrom(encoded);
  if (!result.status.ok()) {
    return result;
  }
  result.status = reader.StreamStoredBlobForRelocation(
      ReadOptions(), index, user_key_size,
      [&result](const Slice& chunk) {
        result.bytes.append(chunk.data(), chunk.size());
        return Status::OK();
      },
      &result.crc32c, &result.metadata_mismatch);
  return result;
}

}  // namespace

TEST_F(BlobFileReaderTest, StoredNormalReadFlagsHeaderKeySizeMismatch) {
  // The record header of a value holds the key size. If the header CRC is
  // good but the key size is not the one the reference metadata gives, the
  // metadata is wrong, not the blob data. Indirect blob GC must see that as a
  // metadata mismatch on both read paths. This test makes such a header: it
  // writes a new key size into the middle record and a matching header CRC.
  StoredNormalTestFile file;
  WriteStoredNormalTestFile(mock_env_.get(), "StoredNormalHeaderKeySize",
                            /*with_statistics=*/false, &file);
  std::string damaged = file.contents;
  {
    const uint64_t record_offset = file.RecordOffset(1);
    // EncodeHeaderTo() takes the key size from the key slice, so the example
    // key is one byte longer than the real key. Only the first three fields
    // and the header CRC are replaced. The blob CRC stays as written.
    const std::string longer_key = file.keys[1] + "x";
    BlobLogRecord record;
    record.key = longer_key;
    record.value = file.values[1];
    std::string header;
    record.EncodeHeaderTo(&header);
    ASSERT_EQ(header.size(), BlobLogRecord::kHeaderSize);
    constexpr size_t kBlobCrcSize = sizeof(uint32_t);
    damaged.replace(record_offset, BlobLogRecord::kHeaderSize - kBlobCrcSize,
                    header, 0, BlobLogRecord::kHeaderSize - kBlobCrcSize);
    // The new header decodes, so its CRC is good.
    BlobLogRecord decoded;
    ASSERT_OK(decoded.DecodeHeaderFrom(
        Slice(damaged.data() + record_offset, BlobLogRecord::kHeaderSize)));
    ASSERT_EQ(decoded.key_size, file.keys[1].size() + 1);
  }
  ASSERT_OK(WriteStringToFile(mock_env_.get(), damaged, file.path));
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenStoredNormalTestFile(file, &reader));

  // Batch path: only the middle value fails. The other two still read.
  std::array<Slice, 3> payloads;
  std::array<Status, 3> statuses;
  std::array<StoredNormalBlobReadRequest, 3> requests;
  for (size_t i = 0; i < requests.size(); ++i) {
    requests[i] = MakeStoredNormalRequest(file.offsets[i], file.sizes[i],
                                          file.keys[i].size(), kNoCompression,
                                          &payloads[i], &statuses[i]);
  }
  CoalescedReadBuffers buffers;
  reader->MultiGetStoredBlobsForRelocation(
      ReadOptions(), /*coalesce_bytes=*/0, requests.size(), requests.data(),
      /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
  for (size_t i : {0, 2}) {
    SCOPED_TRACE(i);
    ASSERT_OK(statuses[i]);
    EXPECT_FALSE(requests[i].metadata_mismatch);
    EXPECT_EQ(payloads[i], file.values[i]);
  }
  EXPECT_TRUE(statuses[1].IsCorruption()) << statuses[1].ToString();
  EXPECT_TRUE(requests[1].metadata_mismatch);
  EXPECT_TRUE(payloads[1].empty());

  // Stream path: the same mismatch, and no value byte reaches the consumer.
  const StoredStreamResult streamed = StreamStoredNormalValue(
      *reader, StoredNormalTestFile::kFileNumber, file.offsets[1],
      file.sizes[1], file.keys[1].size(), kNoCompression);
  EXPECT_TRUE(streamed.status.IsCorruption()) << streamed.status.ToString();
  EXPECT_TRUE(streamed.metadata_mismatch);
  EXPECT_TRUE(streamed.bytes.empty());
  const StoredStreamResult good = StreamStoredNormalValue(
      *reader, StoredNormalTestFile::kFileNumber, file.offsets[2],
      file.sizes[2], file.keys[2].size(), kNoCompression);
  ASSERT_OK(good.status);
  EXPECT_EQ(good.bytes, file.values[2]);
}

TEST_F(BlobFileReaderTest, StoredNormalBatchFlagsOverlappingRecordStart) {
  // The batch read sorts requests by value offset, but a record starts
  // BlobLogRecord::kHeaderSize plus the key size before its value. A key size
  // that is too large moves the record start into the previous record. The
  // read must give that request a metadata mismatch instead of reading two
  // overlapping ranges. The other request still reads.
  StoredNormalTestFile file;
  WriteStoredNormalTestFile(mock_env_.get(), "StoredNormalOverlap",
                            /*with_statistics=*/false, &file);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenStoredNormalTestFile(file, &reader));

  // Read value 1 (A) and value 2 (B). The records of a blob file follow each
  // other with no gap, so A's record ends where B's record starts. An example
  // key size 100 bytes larger than B's key moves B's record start 100 bytes
  // into A's record (A's value is 1000 bytes), and the range is still inside
  // the file.
  constexpr uint64_t kExtraKeySize = 100;
  const uint64_t wrong_key_size = file.keys[2].size() + kExtraKeySize;
  ASSERT_LT(file.offsets[2] - BlobLogRecord::kHeaderSize - wrong_key_size,
            file.offsets[1] + file.sizes[1]);
  ASSERT_GT(file.offsets[2] - BlobLogRecord::kHeaderSize - wrong_key_size,
            file.offsets[1]);

  std::array<Slice, 2> payloads;
  std::array<Status, 2> statuses;
  std::array<StoredNormalBlobReadRequest, 2> requests{
      MakeStoredNormalRequest(file.offsets[1], file.sizes[1],
                              file.keys[1].size(), kNoCompression, &payloads[0],
                              &statuses[0]),
      MakeStoredNormalRequest(file.offsets[2], file.sizes[2], wrong_key_size,
                              kNoCompression, &payloads[1], &statuses[1])};
  for (uint64_t coalesce_bytes : {0, 4096}) {
    SCOPED_TRACE(coalesce_bytes);
    CoalescedReadBuffers buffers;
    reader->MultiGetStoredBlobsForRelocation(
        ReadOptions(), coalesce_bytes, requests.size(), requests.data(),
        /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
    ASSERT_OK(statuses[0]);
    EXPECT_FALSE(requests[0].metadata_mismatch);
    EXPECT_EQ(payloads[0], file.values[1]);
    EXPECT_TRUE(statuses[1].IsCorruption()) << statuses[1].ToString();
    EXPECT_TRUE(requests[1].metadata_mismatch);
    EXPECT_TRUE(payloads[1].empty());
  }
}

TEST_F(BlobFileReaderTest, StoredNormalBatchRejectsRepeatedOffset) {
  // Two requests for the value at the same offset are a caller error, not bad
  // metadata or bad blob data. The second request must get InvalidArgument and
  // no metadata mismatch, because indirect blob GC treats a mismatch as corrupt
  // SST metadata. The other requests still read.
  StoredNormalTestFile file;
  WriteStoredNormalTestFile(mock_env_.get(), "StoredNormalRepeatedOffset",
                            /*with_statistics=*/false, &file);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenStoredNormalTestFile(file, &reader));

  // The value that each request reads: value 1 is requested twice.
  constexpr std::array<size_t, 3> kValues{{1, 1, 2}};
  std::array<Slice, 3> payloads;
  std::array<Status, 3> statuses;
  std::array<StoredNormalBlobReadRequest, 3> requests;
  for (size_t i = 0; i < requests.size(); ++i) {
    const size_t value = kValues[i];
    requests[i] = MakeStoredNormalRequest(
        file.offsets[value], file.sizes[value], file.keys[value].size(),
        kNoCompression, &payloads[i], &statuses[i]);
  }
  CoalescedReadBuffers buffers;
  reader->MultiGetStoredBlobsForRelocation(
      ReadOptions(), /*coalesce_bytes=*/0, requests.size(), requests.data(),
      /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
  for (const size_t i : {0, 2}) {
    SCOPED_TRACE(i);
    ASSERT_OK(statuses[i]);
    EXPECT_EQ(payloads[i], file.values[kValues[i]]);
  }
  EXPECT_TRUE(statuses[1].IsInvalidArgument()) << statuses[1].ToString();
  EXPECT_FALSE(requests[1].metadata_mismatch);
  EXPECT_TRUE(payloads[1].empty());
}

TEST_F(BlobFileReaderTest, StoredNormalReadFlagsBadRangeAndCompression) {
  // Two checks run before any read: the record range must be inside the file,
  // and the compression type must be the one in the blob file header. Both
  // values come from the file, so a failure means the reference metadata is
  // wrong. Both read paths must report it as a metadata mismatch.
  StoredNormalTestFile file;
  WriteStoredNormalTestFile(mock_env_.get(), "StoredNormalRangeCompression",
                            /*with_statistics=*/false, &file);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenStoredNormalTestFile(file, &reader));

  struct Case {
    const char* name;
    uint64_t stored_value_size;
    CompressionType compression;
  };
  // The file is uncompressed. kZSTD is an example of another type; the check
  // fails before any decompression, so ZSTD support is not needed. A stored
  // size equal to the file size always runs past the end of the file.
  const std::array<Case, 2> cases{
      {{"compression", file.sizes[1], kZSTD},
       {"range", file.contents.size(), kNoCompression}}};
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    std::array<Slice, 3> payloads;
    std::array<Status, 3> statuses;
    std::array<StoredNormalBlobReadRequest, 3> requests;
    for (size_t i = 0; i < requests.size(); ++i) {
      requests[i] = MakeStoredNormalRequest(file.offsets[i], file.sizes[i],
                                            file.keys[i].size(), kNoCompression,
                                            &payloads[i], &statuses[i]);
    }
    requests[1].stored_value_size = c.stored_value_size;
    requests[1].compression = c.compression;
    CoalescedReadBuffers buffers;
    reader->MultiGetStoredBlobsForRelocation(
        ReadOptions(), /*coalesce_bytes=*/0, requests.size(), requests.data(),
        /*max_stored_value_size=*/1 << 20, &buffers, /*bytes_read=*/nullptr);
    for (size_t i : {0, 2}) {
      SCOPED_TRACE(i);
      ASSERT_OK(statuses[i]);
      EXPECT_FALSE(requests[i].metadata_mismatch);
      EXPECT_EQ(payloads[i], file.values[i]);
    }
    EXPECT_TRUE(statuses[1].IsCorruption()) << statuses[1].ToString();
    EXPECT_TRUE(requests[1].metadata_mismatch);
    EXPECT_TRUE(payloads[1].empty());

    const StoredStreamResult streamed = StreamStoredNormalValue(
        *reader, StoredNormalTestFile::kFileNumber, file.offsets[1],
        c.stored_value_size, file.keys[1].size(), c.compression);
    EXPECT_TRUE(streamed.status.IsCorruption()) << streamed.status.ToString();
    EXPECT_TRUE(streamed.metadata_mismatch);
    EXPECT_TRUE(streamed.bytes.empty());
  }
}

TEST_F(BlobFileReaderTest, StoredNormalStreamCountsWholeRecord) {
  // A streamed value reads the whole record: the record header, the user key
  // and the stored value. The counters must count all of these bytes in one
  // read, as the batch read does for one record.
  StoredNormalTestFile file;
  WriteStoredNormalTestFile(mock_env_.get(), "StoredNormalStreamCounters",
                            /*with_statistics=*/true, &file);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenStoredNormalTestFile(file, &reader));
  Statistics* const stats = file.options.statistics.get();
  ASSERT_NE(stats, nullptr);

  SetPerfLevel(PerfLevel::kEnableCount);
  auto cleanup = Defer([] { SetPerfLevel(PerfLevel::kDisable); });
  get_perf_context()->Reset();
  const uint64_t ticker_before =
      stats->getTickerCount(BLOB_DB_BLOB_FILE_BYTES_READ);
  const StoredStreamResult streamed = StreamStoredNormalValue(
      *reader, StoredNormalTestFile::kFileNumber, file.offsets[1],
      file.sizes[1], file.keys[1].size(), kNoCompression);
  ASSERT_OK(streamed.status);
  EXPECT_EQ(streamed.bytes, file.values[1]);
  const uint64_t record_size =
      BlobLogRecord::kHeaderSize + file.keys[1].size() + file.sizes[1];
  EXPECT_EQ(stats->getTickerCount(BLOB_DB_BLOB_FILE_BYTES_READ) - ticker_before,
            record_size);
  EXPECT_EQ(get_perf_context()->blob_read_byte, record_size);
  EXPECT_EQ(get_perf_context()->blob_read_count, 1U);
}

TEST(BlobStoredStreamTest, ChecksLengthAndPreservesSourceFailures) {
  const std::string payload = "stored payload";
  // An example record checksum. The writer copies the one the source returns
  // into the trailer as is.
  constexpr uint32_t kRecordChecksum = 0x12345678;
  for (int mode = 0; mode < 4; ++mode) {
    SCOPED_TRACE(mode);
    std::unique_ptr<test::StringSink> sink =
        std::make_unique<test::StringSink>();
    test::StringSink* const sink_ptr = sink.get();
    WritableFileWriter writer(std::move(sink), "stream", FileOptions());
    const Status result = WriteSimpleGen2BlobRecordStream(
        &writer, WriteOptions(), payload.size(), kNoCompression,
        [&](const BlobChunkConsumer& consume, uint32_t* record_checksum) {
          *record_checksum = kRecordChecksum;
          if (mode == 0) {
            return consume(payload);
          }
          if (mode == 1) {
            return consume(Slice(payload.data(), payload.size() - 1));
          }
          if (mode == 2) {
            Status status = consume(payload + "extra");
            EXPECT_TRUE(status.IsCorruption());
            // A buggy source cannot swallow a failed consumer and publish.
            return Status::OK();
          }
          Status status = consume(payload);
          return status.ok() ? Status::IOError("injected source I/O") : status;
        });
    if (mode == 0) {
      ASSERT_OK(result);
    } else if (mode == 3) {
      ASSERT_TRUE(result.IsIOError());
    } else {
      ASSERT_TRUE(result.IsCorruption());
    }
    ASSERT_OK(writer.Flush(IOOptions()));
    ASSERT_EQ(sink_ptr->contents().size(),
              mode == 0 ? payload.size() + kSimpleGen2BlobTrailerSize
                        : (mode == 1 ? payload.size() - 1
                                     : (mode == 2 ? 0 : payload.size())));
    if (mode == 0) {
      const Slice trailer(sink_ptr->contents().data() + payload.size(),
                          kSimpleGen2BlobTrailerSize);
      ASSERT_EQ(static_cast<CompressionType>(trailer[0]), kNoCompression);
      ASSERT_EQ(DecodeFixed32(trailer.data() + 1), kRecordChecksum);
    }
    ASSERT_OK(writer.Close(IOOptions(), nullptr));
  }
}

TEST_F(BlobFileReaderTest, CoalescedStoredReadsAreMonotoneAndDeferPastLimit) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_CoalescedStoredReads"),
      0);
  options.enable_blob_files = true;
  const ImmutableOptions immutable_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t blob_file_number = 1;
  constexpr ExpirationRange expiration_range;
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  constexpr size_t kValues = 64;
  std::vector<std::string> key_strings(kValues);
  std::vector<std::string> blob_strings(kValues);
  std::vector<Slice> keys(kValues);
  std::vector<Slice> blobs(kValues);
  for (size_t i = 0; i < kValues; ++i) {
    key_strings[i] = "key" + std::to_string(1000 + i);
    blob_strings[i] = rnd.RandomString(50 + rnd.Uniform(3000));
    keys[i] = key_strings[i];
    blobs[i] = blob_strings[i];
  }
  std::vector<uint64_t> blob_offsets(kValues);
  std::vector<uint64_t> blob_sizes(kValues);
  WriteBlobFile(immutable_options, column_family_id, /*has_ttl=*/false,
                expiration_range, expiration_range, blob_file_number, keys,
                blobs, kNoCompression, blob_offsets, blob_sizes);
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, ReadOptions(), FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader));

  // Reads the values in `live` with these limits and stores the read count in
  // `reads`. Returns how many values came back before the first deferred one,
  // and checks the bytes of each of them.
  const auto read_live = [&](const std::vector<size_t>& live,
                             uint64_t coalesce_bytes, uint64_t max_read_bytes,
                             uint64_t* reads) {
    std::vector<Slice> payloads(live.size());
    std::vector<Status> statuses(live.size());
    std::vector<StoredNormalBlobReadRequest> requests(live.size());
    for (size_t i = 0; i < live.size(); ++i) {
      const size_t value = live[i];
      requests[i] = MakeStoredNormalRequest(
          blob_offsets[value], blob_sizes[value], keys[value].size(),
          kNoCompression, &payloads[i], &statuses[i]);
    }
    SetPerfLevel(PerfLevel::kEnableCount);
    get_perf_context()->Reset();
    CoalescedReadBuffers buffers;
    reader->MultiGetStoredBlobsForRelocation(
        ReadOptions(), coalesce_bytes, requests.size(), requests.data(),
        max_read_bytes, &buffers, /*bytes_read=*/nullptr);
    *reads = get_perf_context()->blob_read_count;
    SetPerfLevel(PerfLevel::kDisable);
    size_t done = 0;
    while (done < live.size() && statuses[done].ok()) {
      EXPECT_EQ(payloads[done], blobs[live[done]]);
      ++done;
    }
    for (size_t i = done; i < live.size(); ++i) {
      EXPECT_TRUE(statuses[i].IsIncomplete()) << statuses[i].ToString();
    }
    return done;
  };

  // Reads the whole live set as indirect blob GC does: call again from the
  // first deferred value until every value is back. Returns the reads made in
  // total.
  const auto read_all = [&](std::vector<size_t> live, uint64_t coalesce_bytes,
                            uint64_t max_read_bytes) {
    uint64_t total_reads = 0;
    while (!live.empty()) {
      uint64_t reads = 0;
      const size_t done =
          read_live(live, coalesce_bytes, max_read_bytes, &reads);
      EXPECT_GT(done, 0U);
      if (done == 0) {
        break;
      }
      total_reads += reads;
      live.erase(live.begin(), live.begin() + done);
    }
    return total_reads;
  };

  // For the same live set, a larger coalesce_bytes never needs more reads, also
  // when the buffer limit defers reads.
  for (int round = 0; round < 20; ++round) {
    std::vector<size_t> live;
    for (size_t i = 0; i < kValues; ++i) {
      if (rnd.OneIn(2)) {
        live.push_back(i);
      }
    }
    if (live.empty()) {
      live.push_back(0);
    }
    for (uint64_t max_read_bytes : {uint64_t{1} << 20, uint64_t{6000}}) {
      uint64_t previous_reads = std::numeric_limits<uint64_t>::max();
      for (uint64_t coalesce_bytes : {0, 1, 64, 512, 4096, 65536}) {
        SCOPED_TRACE(std::to_string(max_read_bytes) + "/" +
                     std::to_string(coalesce_bytes));
        const uint64_t reads = read_all(live, coalesce_bytes, max_read_bytes);
        EXPECT_LE(reads, previous_reads);
        previous_reads = reads;
      }
    }
  }

  // Every other value is dead, so each coalesced read also reads a dead gap.
  // The buffer holds the requested bytes plus at most max_read_bytes of gaps.
  // Reads past that are deferred, and reading the rest again in later calls
  // returns every value.
  std::vector<size_t> remaining;
  for (size_t i = 0; i < kValues; i += 2) {
    remaining.push_back(i);
  }
  size_t calls = 0;
  while (!remaining.empty()) {
    uint64_t reads = 0;
    const size_t done = read_live(remaining, /*coalesce_bytes=*/4096,
                                  /*max_read_bytes=*/8000, &reads);
    ASSERT_GT(done, 0U);
    remaining.erase(remaining.begin(), remaining.begin() + done);
    ++calls;
  }
  EXPECT_GT(calls, 1U);
}

// Verifies Create() prefers the file size reported by the opened handle over a
// stale path-level size query by returning a readable reader even when the path
// stat intentionally reports 0 for the blob file.
TEST_F(BlobFileReaderTest, CreateReaderUsesOpenedFileSizeWhenPathSizeIsStale) {
  const std::string db_path = test::PerThreadDBPath(
      mock_env_.get(),
      "BlobFileReaderTest_CreateReaderUsesOpenedFileSizeWhenPathSizeIsStale");

  constexpr uint64_t blob_file_number = 1;
  const std::string blob_file_path = BlobFileName(db_path, blob_file_number);

  auto stale_size_fs = std::make_shared<StalePathSizeFileSystem>(
      mock_env_->GetFileSystem(), blob_file_path);
  CompositeEnvWrapper stale_size_env(mock_env_.get(), stale_size_fs);

  Options options;
  options.env = &stale_size_env;
  options.cf_paths.emplace_back(db_path, 0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;
  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  read_options.verify_checksums = false;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader));
  ASSERT_NE(reader, nullptr);

  std::unique_ptr<BlobContents> value;
  uint64_t bytes_read = 0;
  ASSERT_OK(reader->GetBlob(read_options, key, blob_offset, blob_size,
                            kNoCompression,
                            /*prefetch_buffer=*/nullptr,
                            /*allocator=*/nullptr, &value, &bytes_read));
  ASSERT_NE(value, nullptr);
  ASSERT_EQ(value->data(), Slice(blob));
  ASSERT_EQ(bytes_read, blob_size);
}

// Verifies Create() falls back to the path-level GetFileSize() call when the
// opened file handle reports that size queries are unsupported.
TEST_F(BlobFileReaderTest,
       CreateReaderFallsBackToPathSizeWhenOpenedFileSizeNotSupported) {
  const std::string db_path = test::PerThreadDBPath(
      mock_env_.get(),
      "BlobFileReaderTest_"
      "CreateReaderFallsBackToPathSizeWhenOpenedFileSizeNotSupported");

  constexpr uint64_t blob_file_number = 1;
  const std::string blob_file_path = BlobFileName(db_path, blob_file_number);

  auto not_supported_open_file_size_fs =
      std::make_shared<NotSupportedOpenFileSizeFileSystem>(
          mock_env_->GetFileSystem(), blob_file_path);
  CompositeEnvWrapper not_supported_open_file_size_env(
      mock_env_.get(), not_supported_open_file_size_fs);

  Options options;
  options.env = &not_supported_open_file_size_env;
  options.cf_paths.emplace_back(db_path, 0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;
  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  read_options.verify_checksums = false;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader));
  ASSERT_NE(reader, nullptr);

  std::unique_ptr<BlobContents> value;
  uint64_t bytes_read = 0;
  ASSERT_OK(reader->GetBlob(read_options, key, blob_offset, blob_size,
                            kNoCompression,
                            /*prefetch_buffer=*/nullptr,
                            /*allocator=*/nullptr, &value, &bytes_read));
  ASSERT_NE(value, nullptr);
  ASSERT_EQ(value->data(), Slice(blob));
  ASSERT_EQ(bytes_read, blob_size);
}

// Verifies Create() propagates a real error from the opened file handle's
// GetFileSize() rather than masking it with any path-level fallback.
TEST_F(BlobFileReaderTest, CreateReaderPropagatesOpenedFileSizeError) {
  const std::string db_path = test::PerThreadDBPath(
      mock_env_.get(),
      "BlobFileReaderTest_CreateReaderPropagatesOpenedFileSizeError");

  constexpr uint64_t blob_file_number = 1;
  const std::string blob_file_path = BlobFileName(db_path, blob_file_number);

  auto failing_open_file_size_fs =
      std::make_shared<FailingOpenFileSizeFileSystem>(
          mock_env_->GetFileSystem(), blob_file_path);
  CompositeEnvWrapper failing_open_file_size_env(mock_env_.get(),
                                                 failing_open_file_size_fs);

  Options options;
  options.env = &failing_open_file_size_env;
  options.cf_paths.emplace_back(db_path, 0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;
  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  Status s = BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_EQ(reader, nullptr);
}

// Verifies Create() also propagates errors from the path-level fallback size
// query when the opened file handle only reports NotSupported for GetFileSize.
TEST_F(
    BlobFileReaderTest,
    CreateReaderPropagatesFallbackPathSizeErrorWhenOpenedFileSizeNotSupported) {
  const std::string db_path =
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_"
                            "CreateReaderPropagatesFallbackPathSizeErrorWhenOpe"
                            "nedFileSizeNotSupported");

  constexpr uint64_t blob_file_number = 1;
  const std::string blob_file_path = BlobFileName(db_path, blob_file_number);

  auto failing_fallback_path_size_fs =
      std::make_shared<FailingFallbackPathSizeFileSystem>(
          mock_env_->GetFileSystem(), blob_file_path);
  CompositeEnvWrapper failing_fallback_path_size_env(
      mock_env_.get(), failing_fallback_path_size_fs);

  Options options;
  options.env = &failing_fallback_path_size_env;
  options.cf_paths.emplace_back(db_path, 0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;
  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  Status s = BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      /*blob_file_read_hist=*/nullptr, blob_file_number, nullptr /*IOTracer*/,
      &reader);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_EQ(reader, nullptr);
}

TEST_F(BlobFileReaderTest, Malformed) {
  // Write a blob file consisting of nothing but a header, and make sure we
  // detect the error when we open it for reading

  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "BlobFileReaderTest_Malformed"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t blob_file_number = 1;

  {
    constexpr bool has_ttl = false;
    constexpr ExpirationRange expiration_range;

    const std::string blob_file_path =
        BlobFileName(immutable_options.cf_paths.front().path, blob_file_number);

    std::unique_ptr<FSWritableFile> file;
    ASSERT_OK(NewWritableFile(immutable_options.fs.get(), blob_file_path, &file,
                              FileOptions()));

    std::unique_ptr<WritableFileWriter> file_writer(
        new WritableFileWriter(std::move(file), blob_file_path, FileOptions(),
                               immutable_options.clock));

    constexpr Statistics* statistics = nullptr;
    constexpr bool use_fsync = false;
    constexpr bool do_flush = false;

    BlobLogWriter blob_log_writer(std::move(file_writer),
                                  immutable_options.clock, statistics,
                                  blob_file_number, use_fsync, do_flush);

    BlobLogHeader header(column_family_id, kNoCompression, has_ttl,
                         expiration_range);

    ASSERT_OK(blob_log_writer.WriteHeader(WriteOptions(), header));
  }

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_TRUE(BlobFileReader::Create(immutable_options, read_options,
                                     FileOptions(), column_family_id,
                                     blob_file_read_hist, blob_file_number,
                                     nullptr /*IOTracer*/, &reader)
                  .IsCorruption());
}

TEST_F(BlobFileReaderTest, TTL) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "BlobFileReaderTest_TTL"), 0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = true;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_TRUE(BlobFileReader::Create(immutable_options, read_options,
                                     FileOptions(), column_family_id,
                                     blob_file_read_hist, blob_file_number,
                                     nullptr /*IOTracer*/, &reader)
                  .IsCorruption());
}

TEST_F(BlobFileReaderTest, ExpirationRangeInHeader) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_ExpirationRangeInHeader"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  const ExpirationRange expiration_range_header(
      1, 2);  // can be made constexpr when we adopt C++14
  constexpr ExpirationRange expiration_range_footer;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl,
                expiration_range_header, expiration_range_footer,
                blob_file_number, key, blob, kNoCompression, &blob_offset,
                &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_TRUE(BlobFileReader::Create(immutable_options, read_options,
                                     FileOptions(), column_family_id,
                                     blob_file_read_hist, blob_file_number,
                                     nullptr /*IOTracer*/, &reader)
                  .IsCorruption());
}

TEST_F(BlobFileReaderTest, ExpirationRangeInFooter) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_ExpirationRangeInFooter"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range_header;
  const ExpirationRange expiration_range_footer(
      1, 2);  // can be made constexpr when we adopt C++14
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl,
                expiration_range_header, expiration_range_footer,
                blob_file_number, key, blob, kNoCompression, &blob_offset,
                &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_TRUE(BlobFileReader::Create(immutable_options, read_options,
                                     FileOptions(), column_family_id,
                                     blob_file_read_hist, blob_file_number,
                                     nullptr /*IOTracer*/, &reader)
                  .IsCorruption());
}

TEST_F(BlobFileReaderTest, IncorrectColumnFamily) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_IncorrectColumnFamily"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;

  constexpr uint32_t incorrect_column_family_id = 2;
  const ReadOptions read_options;
  ASSERT_TRUE(BlobFileReader::Create(immutable_options, read_options,
                                     FileOptions(), incorrect_column_family_id,
                                     blob_file_read_hist, blob_file_number,
                                     nullptr /*IOTracer*/, &reader)
                  .IsCorruption());
}

TEST_F(BlobFileReaderTest, RelocationFileOfAnotherColumnFamilyIsRejected) {
  // A relocation file records the ID of the column family that wrote it in its
  // table properties. The reader compares it with the ID of the column family
  // that opens the file, so a wrong MANIFEST record cannot make one column
  // family read another column family's relocation file.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "RelocationFileOfAnotherColumnFamily"),
      0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint32_t other_column_family_id = 2;
  constexpr uint64_t relocation_file_number = 400;
  const std::string payload = "relocated-value";
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number,
                      {{/*origin_file_number=*/100,
                        /*original_value_offset=*/10, payload, kNoCompression}},
                      &metadata, &file_size);
  const BlobPhysicalFile file =
      RelocationPhysicalFile(relocation_file_number, file_size, metadata);

  // The column family that wrote the file opens it.
  {
    std::unique_ptr<BlobFileReader> reader;
    ASSERT_OK(OpenRelocationReader(
        immutable_options, ReadOptions(), FileOptions(), column_family_id, file,
        /*db_session_id=*/"reader", table_options,
        mutable_cf_options.compression_manager.get(), &reader));
  }
  // Another column family gets Corruption.
  std::unique_ptr<BlobFileReader> reader;
  const Status status = OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(), other_column_family_id,
      file, /*db_session_id=*/"reader", table_options,
      mutable_cf_options.compression_manager.get(), &reader);
  ASSERT_EQ(status.code(), Status::kCorruption) << status.ToString();
  ASSERT_NE(status.ToString().find("Blob relocation column family mismatch"),
            std::string::npos)
      << status.ToString();
  ASSERT_EQ(reader, nullptr);
}

TEST_F(BlobFileReaderTest, BlobCRCError) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "BlobFileReaderTest_BlobCRCError"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader));

  SyncPoint::GetInstance()->SetCallBack(
      "BlobFileReader::VerifyBlob:CheckBlobCRC", [](void* arg) {
        BlobLogRecord* const record = static_cast<BlobLogRecord*>(arg);
        assert(record);

        record->blob_crc = 0xfaceb00c;
      });

  SyncPoint::GetInstance()->EnableProcessing();

  constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
  constexpr MemoryAllocator* allocator = nullptr;

  std::unique_ptr<BlobContents> value;
  uint64_t bytes_read = 0;

  ASSERT_TRUE(reader
                  ->GetBlob(ReadOptions(), key, blob_offset, blob_size,
                            kNoCompression, prefetch_buffer, allocator, &value,
                            &bytes_read)
                  .IsCorruption());
  ASSERT_EQ(value, nullptr);
  ASSERT_EQ(bytes_read, 0);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(BlobFileReaderTest, Compression) {
  if (!Snappy_Supported()) {
    return;
  }

  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(), "BlobFileReaderTest_Compression"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob,
                kSnappyCompression, &blob_offset, &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader));

  // Make sure the blob can be retrieved with and without checksum verification
  read_options.verify_checksums = false;

  constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
  constexpr MemoryAllocator* allocator = nullptr;

  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_OK(reader->GetBlob(read_options, key, blob_offset, blob_size,
                              kSnappyCompression, prefetch_buffer, allocator,
                              &value, &bytes_read));
    ASSERT_NE(value, nullptr);
    ASSERT_EQ(value->data(), blob);
    ASSERT_EQ(bytes_read, blob_size);
  }

  read_options.verify_checksums = true;

  {
    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_OK(reader->GetBlob(read_options, key, blob_offset, blob_size,
                              kSnappyCompression, prefetch_buffer, allocator,
                              &value, &bytes_read));
    ASSERT_NE(value, nullptr);
    ASSERT_EQ(value->data(), blob);

    constexpr uint64_t key_size = sizeof(key) - 1;
    ASSERT_EQ(bytes_read,
              BlobLogRecord::CalculateAdjustmentForRecordHeader(key_size) +
                  blob_size);
  }
}

TEST_F(BlobFileReaderTest, UncompressionError) {
  if (!Snappy_Supported()) {
    return;
  }

  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderTest_UncompressionError"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob,
                kSnappyCompression, &blob_offset, &blob_size);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader));

  SyncPoint::GetInstance()->SetCallBack(
      "UncompressBlobContentsIfNeeded:TamperWithResult", [](void* arg) {
        auto* result = static_cast<Status*>(arg);
        assert(result);

        *result = Status::Corruption("Injected result");
      });

  SyncPoint::GetInstance()->EnableProcessing();

  constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
  constexpr MemoryAllocator* allocator = nullptr;

  std::unique_ptr<BlobContents> value;
  uint64_t bytes_read = 0;

  ASSERT_EQ(reader
                ->GetBlob(ReadOptions(), key, blob_offset, blob_size,
                          kSnappyCompression, prefetch_buffer, allocator,
                          &value, &bytes_read)
                .code(),
            Status::Code::kCorruption);
  ASSERT_EQ(value, nullptr);
  ASSERT_EQ(bytes_read, 0);

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

class BlobFileReaderIOErrorTest
    : public testing::Test,
      public testing::WithParamInterface<std::string> {
 protected:
  BlobFileReaderIOErrorTest() : sync_point_(GetParam()) {
    mock_env_.reset(MockEnv::Create(Env::Default()));
    fault_injection_env_.reset(new FaultInjectionTestEnv(mock_env_.get()));
  }

  std::unique_ptr<Env> mock_env_;
  std::unique_ptr<FaultInjectionTestEnv> fault_injection_env_;
  std::string sync_point_;
};

INSTANTIATE_TEST_CASE_P(BlobFileReaderTest, BlobFileReaderIOErrorTest,
                        ::testing::ValuesIn(std::vector<std::string>{
                            "BlobFileReader::OpenFile:NewRandomAccessFile",
                            "BlobFileReader::ReadHeader:ReadFromFile",
                            "BlobFileReader::ReadFooter:ReadFromFile",
                            "BlobFileReader::GetBlob:ReadFromFile"}));

TEST_P(BlobFileReaderIOErrorTest, IOError) {
  // Simulates an I/O error during the specified step

  Options options;
  options.env = fault_injection_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(fault_injection_env_.get(),
                            "BlobFileReaderIOErrorTest_IOError"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [this](void* /* arg */) {
    fault_injection_env_->SetFilesystemActive(false,
                                              Status::IOError(sync_point_));
  });
  SyncPoint::GetInstance()->EnableProcessing();

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  const Status s = BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader);

  const bool fail_during_create =
      (sync_point_ != "BlobFileReader::GetBlob:ReadFromFile");

  if (fail_during_create) {
    ASSERT_TRUE(s.IsIOError());
  } else {
    ASSERT_OK(s);

    constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
    constexpr MemoryAllocator* allocator = nullptr;

    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(ReadOptions(), key, blob_offset, blob_size,
                              kNoCompression, prefetch_buffer, allocator,
                              &value, &bytes_read)
                    .IsIOError());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

class BlobFileReaderDecodingErrorTest
    : public testing::Test,
      public testing::WithParamInterface<std::string> {
 protected:
  BlobFileReaderDecodingErrorTest() : sync_point_(GetParam()) {
    mock_env_.reset(MockEnv::Create(Env::Default()));
  }

  std::unique_ptr<Env> mock_env_;
  std::string sync_point_;
};

INSTANTIATE_TEST_CASE_P(BlobFileReaderTest, BlobFileReaderDecodingErrorTest,
                        ::testing::ValuesIn(std::vector<std::string>{
                            "BlobFileReader::ReadHeader:TamperWithResult",
                            "BlobFileReader::ReadFooter:TamperWithResult",
                            "BlobFileReader::GetBlob:TamperWithResult"}));

TEST_P(BlobFileReaderDecodingErrorTest, DecodingError) {
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(mock_env_.get(),
                            "BlobFileReaderDecodingErrorTest_DecodingError"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr char key[] = "key";
  constexpr char blob[] = "blob";

  uint64_t blob_offset = 0;
  uint64_t blob_size = 0;

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, key, blob, kNoCompression,
                &blob_offset, &blob_size);

  SyncPoint::GetInstance()->SetCallBack(sync_point_, [](void* arg) {
    Slice* const slice = static_cast<Slice*>(arg);
    assert(slice);
    assert(!slice->empty());

    slice->remove_prefix(1);
  });

  SyncPoint::GetInstance()->EnableProcessing();

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;
  const ReadOptions read_options;
  const Status s = BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader);

  const bool fail_during_create =
      sync_point_ != "BlobFileReader::GetBlob:TamperWithResult";

  if (fail_during_create) {
    ASSERT_TRUE(s.IsCorruption());
  } else {
    ASSERT_OK(s);

    constexpr FilePrefetchBuffer* prefetch_buffer = nullptr;
    constexpr MemoryAllocator* allocator = nullptr;

    std::unique_ptr<BlobContents> value;
    uint64_t bytes_read = 0;

    ASSERT_TRUE(reader
                    ->GetBlob(ReadOptions(), key, blob_offset, blob_size,
                              kNoCompression, prefetch_buffer, allocator,
                              &value, &bytes_read)
                    .IsCorruption());
    ASSERT_EQ(value, nullptr);
    ASSERT_EQ(bytes_read, 0);
  }

  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(BlobFileReaderTest, MultiGetBlobWithFailedValidation) {
  // Test that MultiGetBlob correctly handles the case where some requests
  // fail validation. The adjustments vector is only populated for requests
  // that pass validation, so the indices must track correctly.
  Options options;
  options.env = mock_env_.get();
  options.cf_paths.emplace_back(
      test::PerThreadDBPath(
          mock_env_.get(),
          "BlobFileReaderTest_MultiGetBlobWithFailedValidation"),
      0);
  options.enable_blob_files = true;

  ImmutableOptions immutable_options(options);

  constexpr uint32_t column_family_id = 1;
  constexpr bool has_ttl = false;
  constexpr ExpirationRange expiration_range;
  constexpr uint64_t blob_file_number = 1;
  constexpr size_t num_blobs = 3;
  const std::vector<std::string> key_strs = {"key1", "key2", "key3"};
  const std::vector<std::string> blob_strs = {"blob1", "blob2", "blob3"};

  const std::vector<Slice> keys = {key_strs[0], key_strs[1], key_strs[2]};
  const std::vector<Slice> blobs = {blob_strs[0], blob_strs[1], blob_strs[2]};

  std::vector<uint64_t> blob_offsets(keys.size());
  std::vector<uint64_t> blob_sizes(keys.size());

  WriteBlobFile(immutable_options, column_family_id, has_ttl, expiration_range,
                expiration_range, blob_file_number, keys, blobs, kNoCompression,
                blob_offsets, blob_sizes);

  constexpr HistogramImpl* blob_file_read_hist = nullptr;

  std::unique_ptr<BlobFileReader> reader;

  ReadOptions read_options;
  ASSERT_OK(BlobFileReader::Create(
      immutable_options, read_options, FileOptions(), column_family_id,
      blob_file_read_hist, blob_file_number, nullptr /*IOTracer*/, &reader));

  // Enable checksum verification so adjustments are non-zero
  read_options.verify_checksums = true;
  constexpr MemoryAllocator* allocator = nullptr;

  // Fail the first request by giving it an invalid offset (too small).
  // This causes the first request to be skipped in the adjustments vector,
  // so adjustments has only 2 entries (for blobs 1 and 2), while blob_reqs
  // has 3 entries. Without the fix, adjustments[i] would use the wrong
  // index for the remaining valid requests.
  std::array<Status, num_blobs> statuses_buf;
  std::array<BlobReadRequest, num_blobs> requests_buf;
  autovector<std::pair<BlobReadRequest*, std::unique_ptr<BlobContents>>>
      blob_reqs;

  // First request: invalid offset (too small, will fail validation)
  requests_buf[0] = BlobReadRequest(keys[0], /*offset=*/0, blob_sizes[0],
                                    kNoCompression, nullptr, &statuses_buf[0]);
  // Second and third requests: valid
  requests_buf[1] = BlobReadRequest(keys[1], blob_offsets[1], blob_sizes[1],
                                    kNoCompression, nullptr, &statuses_buf[1]);
  requests_buf[2] = BlobReadRequest(keys[2], blob_offsets[2], blob_sizes[2],
                                    kNoCompression, nullptr, &statuses_buf[2]);

  for (size_t i = 0; i < num_blobs; ++i) {
    blob_reqs.emplace_back(&requests_buf[i], std::unique_ptr<BlobContents>());
  }

  uint64_t bytes_read = 0;
  reader->MultiGetBlob(read_options, allocator, blob_reqs, &bytes_read);

  // First request should fail validation
  ASSERT_TRUE(statuses_buf[0].IsCorruption());
  ASSERT_EQ(blob_reqs[0].second, nullptr);

  // Second and third requests should succeed with correct data
  ASSERT_OK(statuses_buf[1]);
  ASSERT_NE(blob_reqs[1].second, nullptr);
  ASSERT_EQ(blob_reqs[1].second->data(), blobs[1]);

  ASSERT_OK(statuses_buf[2]);
  ASSERT_NE(blob_reqs[2].second, nullptr);
  ASSERT_EQ(blob_reqs[2].second->data(), blobs[2]);
}

TEST(BlobRelocationTracerTest, RelocationReadsReachBlockCacheTrace) {
  // BlobFileCache passes the DB's block cache tracer to the relocation file
  // readers it opens. So, while a block cache trace runs, the block reads of a
  // relocation file are in the trace with the caller kBlobRelocationFileRead:
  // cache misses, cache hits, and each block of a batched read of several
  // missing blocks. Without a tracer (nullptr), the same read works and
  // nothing is traced.
  //
  // For example, relocation file 700 holds three values of origin blob file
  // 100.
  constexpr uint32_t kColumnFamilyId = 1;
  constexpr uint64_t kFileNumber = 700;
  constexpr uint64_t kOrigin = 100;
  Env* const env = Env::Default();
  const std::string path =
      test::PerThreadDBPath(env, "BlobRelocationTracerTest");
  ASSERT_OK(DestroyDir(env, path));
  ASSERT_OK(env->CreateDirIfMissing(path));
  Options options;
  options.env = env;
  options.cf_paths.emplace_back(path, 0);
  options.enable_blob_files = true;
  BlockBasedTableOptions table_options;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const FileOptions file_options{DBOptions(options)};
  const MutableCFOptions mutable_cf_options(options);
  const std::vector<std::string> payloads{"value-a", "value-b", "value-c"};
  std::vector<RelocationTestRecord> records;
  for (size_t i = 0; i < payloads.size(); ++i) {
    records.push_back(
        {kOrigin, 10 + i * 100, Slice(payloads[i]), kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      kColumnFamilyId, kFileNumber, records, &metadata,
                      &file_size);
  const BlobPhysicalFile physical_file =
      RelocationPhysicalFile(kFileNumber, file_size, metadata);
  std::string encoded;
  BlobIndex::EncodeIndirectBlob(
      &encoded, kOrigin,
      {.origin_file_number = kOrigin,
       .original_value_offset = records[1].original_value_offset,
       .stored_value_size = payloads[1].size(),
       .compression = kNoCompression});
  BlobIndex blob_index;
  ASSERT_OK(blob_index.DecodeFrom(encoded));
  // Opens `file` through a new BlobFileCache with `tracer`, then reads the
  // second value `reads` times. Each call gets a new, empty block cache, so
  // the first read misses in the cache and later reads hit. The table reader
  // traces only block cache lookups, and the index block is kept in the block
  // cache so that its lookup is traced too. With `pin`, the open reads and
  // keeps all location blocks of the file
  // (pin_blob_relocation_location_blocks).
  const auto read = [&](BlockCacheTracer* tracer, const BlobPhysicalFile& file,
                        int reads, bool pin) {
    BlockBasedTableOptions read_table_options = table_options;
    read_table_options.block_cache = NewLRUCache(8 << 20);
    read_table_options.cache_index_and_filter_blocks = true;
    MutableCFOptions read_cf_options = mutable_cf_options;
    read_cf_options.table_factory.reset(
        NewBlockBasedTableFactory(read_table_options));
    read_cf_options.pin_blob_relocation_location_blocks = pin;
    // The readers get their own cache. A reader holds the table options,
    // which hold the block cache, so a reader in the block cache would keep
    // that cache alive forever.
    std::shared_ptr<Cache> file_cache = NewLRUCache(1024);
    BlobFileCache blob_file_cache(
        file_cache.get(), &immutable_options, &file_options, kColumnFamilyId,
        /*blob_file_read_hist=*/nullptr, /*io_tracer=*/nullptr,
        /*db_session_id=*/"session", tracer);
    CacheHandleGuard<BlobFileReader> reader;
    ASSERT_OK(blob_file_cache.GetRelocationFileReader(
        ReadOptions(), file, read_cf_options, &reader));
    for (int i = 0; i < reads; ++i) {
      std::unique_ptr<BlobContents> value;
      ASSERT_OK(GetFromRelocationFile(*reader.GetValue(), ReadOptions(),
                                      blob_index, /*range_offset=*/0,
                                      kWholeBlobLength, /*allocator=*/nullptr,
                                      &value, /*bytes_read=*/nullptr));
      ASSERT_EQ(value->data(), payloads[1]);
    }
  };
  // Runs `fn` with a tracer that traces, and returns the trace records with
  // the caller kBlobRelocationFileRead.
  const auto traced = [&](const std::function<void(BlockCacheTracer*)>& fn) {
    const std::string trace_path = path + "/block_cache_trace";
    std::vector<BlockCacheTraceRecord> result;
    {
      std::unique_ptr<TraceWriter> trace_writer;
      EXPECT_OK(
          NewFileTraceWriter(env, EnvOptions(), trace_path, &trace_writer));
      BlockCacheTracer tracer;
      EXPECT_OK(tracer.StartTrace(
          BlockCacheTraceOptions(),
          NewBlockCacheTraceWriter(env->GetSystemClock().get(),
                                   BlockCacheTraceWriterOptions(),
                                   std::move(trace_writer))));
      fn(&tracer);
      tracer.EndTrace();
    }
    std::unique_ptr<TraceReader> trace_reader;
    EXPECT_OK(NewFileTraceReader(env, EnvOptions(), trace_path, &trace_reader));
    BlockCacheTraceReader reader(std::move(trace_reader));
    BlockCacheTraceHeader header{};
    EXPECT_OK(reader.ReadHeader(&header));
    BlockCacheTraceRecord record;
    while (reader.ReadAccess(&record).ok()) {
      if (record.caller == TableReaderCaller::kBlobRelocationFileRead) {
        result.push_back(record);
      }
    }
    EXPECT_OK(env->DeleteFile(trace_path));
    return result;
  };
  const auto is_data_block = [](const BlockCacheTraceRecord& record) {
    return record.block_type == TraceType::kBlockTraceDataBlock;
  };

  // No tracer: the read works.
  read(/*tracer=*/nullptr, physical_file, /*reads=*/1, /*pin=*/false);

  // One cold read: the trace gets kBlobRelocationFileRead records.
  {
    const std::vector<BlockCacheTraceRecord> records_read =
        traced([&](BlockCacheTracer* tracer) {
          read(tracer, physical_file, /*reads=*/1, /*pin=*/false);
        });
    ASSERT_GT(records_read.size(), 0U);
  }

  // A second read of the same value finds the data block in the block cache.
  // The cache hit is traced too.
  {
    const std::vector<BlockCacheTraceRecord> records_read =
        traced([&](BlockCacheTracer* tracer) {
          read(tracer, physical_file, /*reads=*/2, /*pin=*/false);
        });
    ASSERT_TRUE(std::any_of(records_read.begin(), records_read.end(),
                            [&](const BlockCacheTraceRecord& record) {
                              return is_data_block(record) &&
                                     record.is_cache_hit;
                            }));
  }

  // Several cold data blocks in one call: an open with pinned location blocks
  // reads every data block of the file in batches. Each data block gets one
  // trace record, a cache miss. For example, relocation file 701 holds 5000
  // values of origin 100, so its location entries fill more than one 4 KB
  // data block.
  {
    constexpr uint64_t kLargeFileNumber = 701;
    std::vector<std::string> large_payloads;
    std::vector<RelocationTestRecord> large_records;
    for (int i = 0; i < 5000; ++i) {
      large_payloads.push_back("value-" + std::to_string(1000000 + i));
    }
    for (int i = 0; i < 5000; ++i) {
      large_records.push_back({kOrigin, static_cast<uint64_t>(10 + i * 100),
                               Slice(large_payloads[i]), kNoCompression});
    }
    BlobRelocationFileMetadata large_metadata;
    uint64_t large_file_size = 0;
    WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                        kColumnFamilyId, kLargeFileNumber, large_records,
                        &large_metadata, &large_file_size);
    std::unique_ptr<RandomAccessFileReader> file_reader;
    ASSERT_OK(RandomAccessFileReader::Create(
        immutable_options.fs, BlobFileName(path, kLargeFileNumber),
        FileOptions(), &file_reader, /*dbg=*/nullptr));
    std::unique_ptr<TableProperties> properties;
    ASSERT_OK(ReadTableProperties(
        file_reader.get(), large_file_size, kBlockBasedTableMagicNumber,
        immutable_options, ReadOptions(), &properties));
    ASSERT_GE(properties->num_data_blocks, 2U);
    // The open alone reads all data blocks, so this case reads no value.
    const BlobPhysicalFile large_file = RelocationPhysicalFile(
        kLargeFileNumber, large_file_size, large_metadata);
    const std::vector<BlockCacheTraceRecord> records_read =
        traced([&](BlockCacheTracer* tracer) {
          read(tracer, large_file, /*reads=*/0, /*pin=*/true);
        });
    std::set<std::string> data_blocks;
    size_t data_block_records = 0;
    for (const BlockCacheTraceRecord& record : records_read) {
      if (is_data_block(record)) {
        EXPECT_FALSE(record.is_cache_hit);
        data_blocks.insert(record.block_key);
        ++data_block_records;
      }
    }
    ASSERT_EQ(data_block_records, properties->num_data_blocks);
    ASSERT_EQ(data_blocks.size(), properties->num_data_blocks);
  }
  ASSERT_OK(DestroyDir(env, path));
}

namespace {
// A compressor that asks for a data-block dictionary, the way a custom
// compression manager can: dictionary sampling (even with max_dict_bytes = 0),
// or a pre-defined dictionary. Other block types keep the wrapped guidance.
class DictAskingCompressor : public CompressorWrapper {
 public:
  DictAskingCompressor(std::unique_ptr<Compressor> wrapped, DictConfig ask)
      : CompressorWrapper(std::move(wrapped)), ask_(std::move(ask)) {}
  const char* Name() const override { return "DictAskingCompressor"; }
  DictConfig GetDictGuidance(CacheEntryRole block_type) const override {
    if (block_type == CacheEntryRole::kDataBlock) {
      return ask_;
    }
    return wrapped_->GetDictGuidance(block_type);
  }
  // Forwards to the built-in compressor, which can make a dictionary
  // compressor (CompressorWrapper asserts that the wrapped one cannot).
  std::unique_ptr<Compressor> MaybeCloneSpecialized(
      CacheEntryRole block_type, DictConfigArgs&& dict_config) const override {
    return wrapped_->MaybeCloneSpecialized(block_type, std::move(dict_config));
  }
  std::unique_ptr<Compressor> Clone() const override {
    return std::make_unique<DictAskingCompressor>(wrapped_->Clone(), ask_);
  }

 private:
  const DictConfig ask_;
};

class DictAskingManager : public CompressionManagerWrapper {
 public:
  explicit DictAskingManager(Compressor::DictConfig ask)
      : CompressionManagerWrapper(GetBuiltinV2CompressionManager()),
        ask_(std::move(ask)) {}
  const char* Name() const override { return "DictAskingManager"; }
  std::unique_ptr<Compressor> GetCompressorForSST(
      const FilterBuildingContext& context, const CompressionOptions& opts,
      CompressionType preferred) override {
    ++compressors_made;
    std::unique_ptr<Compressor> compressor =
        wrapped_->GetCompressorForSST(context, opts, preferred);
    if (compressor == nullptr) {
      return compressor;
    }
    return std::make_unique<DictAskingCompressor>(std::move(compressor), ask_);
  }
  int compressors_made = 0;

 private:
  const Compressor::DictConfig ask_;
};
// The first supported compression type that can use a dictionary (LZ4 or
// ZSTD), or kNoCompression if neither is supported.
CompressionType DictionaryCompressionForTest() {
  for (CompressionType candidate : {kLZ4Compression, kZSTD}) {
    if (CompressionTypeSupported(candidate)) {
      return candidate;
    }
  }
  return kNoCompression;
}

// Writes a relocation file with a compression manager that asks for `ask` as
// the data-block dictionary guidance, under directory `path_name` of `env`.
// Checks that the file starts and that every value reads back, and that the
// file has no compression dictionary block.
void CheckRelocationFileIgnoresDictionary(Env* env,
                                          const Compressor::DictConfig& ask,
                                          const std::string& path_name,
                                          CompressionType compression) {
  Options options;
  options.env = env;
  options.cf_paths.emplace_back(test::PerThreadDBPath(env, path_name), 0);
  options.enable_blob_files = true;
  options.compression = compression;
  auto manager = std::make_shared<DictAskingManager>(ask);
  options.compression_manager = manager;
  BlockBasedTableOptions table_options;
  table_options.format_version = 7;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  const ImmutableOptions immutable_options(options);
  const MutableCFOptions mutable_cf_options(options);
  constexpr uint32_t column_family_id = 1;
  constexpr uint64_t origin = 100;
  constexpr uint64_t relocation_file_number = 900;
  std::vector<std::string> payloads;
  std::vector<RelocationTestRecord> records;
  for (int i = 0; i < 40; ++i) {
    payloads.push_back("value-" + std::to_string(i));
  }
  for (int i = 0; i < 40; ++i) {
    records.push_back({origin, static_cast<uint64_t>(10 + i * 100), payloads[i],
                       kNoCompression});
  }
  BlobRelocationFileMetadata metadata;
  uint64_t file_size = 0;
  WriteRelocationFile(immutable_options, mutable_cf_options, table_options,
                      column_family_id, relocation_file_number, records,
                      &metadata, &file_size);
  if (::testing::Test::HasFatalFailure()) {
    return;
  }
  // The builder used the custom manager.
  ASSERT_GE(manager->compressors_made, 1);

  // Every value reads back.
  std::unique_ptr<BlobFileReader> reader;
  ASSERT_OK(OpenRelocationReader(
      immutable_options, ReadOptions(), FileOptions(), column_family_id,
      RelocationPhysicalFile(relocation_file_number, file_size, metadata),
      /*db_session_id=*/"reader", table_options, manager.get(), &reader));
  for (size_t i = 0; i < records.size(); ++i) {
    std::string encoded;
    BlobIndex::EncodeIndirectBlob(
        &encoded, origin,
        {.origin_file_number = origin,
         .original_value_offset = records[i].original_value_offset,
         .stored_value_size = payloads[i].size(),
         .compression = kNoCompression});
    BlobIndex index;
    ASSERT_OK(index.DecodeFrom(encoded));
    std::unique_ptr<BlobContents> value;
    ASSERT_OK(GetFromRelocationFile(*reader, ReadOptions(), index,
                                    /*range_offset=*/0, kWholeBlobLength,
                                    /*allocator=*/nullptr, &value,
                                    /*bytes_read=*/nullptr));
    EXPECT_EQ(value->data(), payloads[i]) << i;
  }

  // The file has no compression dictionary block.
  std::unique_ptr<RandomAccessFileReader> file_reader;
  ASSERT_OK(RandomAccessFileReader::Create(
      immutable_options.fs,
      BlobFileName(immutable_options.cf_paths.front().path,
                   relocation_file_number),
      FileOptions(), &file_reader, /*dbg=*/nullptr));
  BlockHandle dict_handle;
  const Status dict_status = FindMetaBlockInFile(
      file_reader.get(), file_size, kBlockBasedTableMagicNumber,
      immutable_options, ReadOptions(), kCompressionDictBlockName,
      &dict_handle);
  // FindMetaBlockInFile() reports a missing meta block as Corruption
  // "Cannot find the meta block"; a file with a dictionary returns OK.
  ASSERT_EQ(dict_status.code(), Status::Code::kCorruption)
      << dict_status.ToString();
  ASSERT_NE(dict_status.ToString().find("Cannot find the meta block"),
            std::string::npos)
      << dict_status.ToString();
}
}  // namespace

// A compression manager that asks for a data-block dictionary works for normal
// SSTs. A relocation file must still start with it (indirect blob GC would
// otherwise fail its job), and its location blocks get no dictionary.
TEST_F(BlobFileReaderTest, RelocationFileIgnoresDictionarySampling) {
  const CompressionType compression = DictionaryCompressionForTest();
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("Test requires LZ4 or ZSTD support");
    return;
  }
  // Dictionary sampling, even though the builder sets max_dict_bytes = 0.
  CheckRelocationFileIgnoresDictionary(
      mock_env_.get(), Compressor::DictSampling{/*max_sample_bytes=*/64 << 10},
      "RelocationIgnoresDictionarySampling", compression);
}

TEST_F(BlobFileReaderTest, RelocationFileIgnoresPreDefinedDictionary) {
  const CompressionType compression = DictionaryCompressionForTest();
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("Test requires LZ4 or ZSTD support");
    return;
  }
  CheckRelocationFileIgnoresDictionary(
      mock_env_.get(), Compressor::DictPreDefined{std::string(4096, 'd')},
      "RelocationIgnoresPreDefinedDictionary", compression);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
