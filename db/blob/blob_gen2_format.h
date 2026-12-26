//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>

#include "cache/cache_key.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/io_status.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "util/aligned_buffer.h"

namespace ROCKSDB_NAMESPACE {

struct ReadOptions;
struct WriteOptions;
class RandomAccessFileReader;
class WritableFileWriter;
class Slice;
enum ChecksumType : char;

// "SimpleGen2Blob" is the second-generation on-disk format for a blob payload
// referenced by a same-file / context-relative blob index. A record is just the
// payload bytes followed by a small block-style trailer:
//
//   <payload bytes> <1-byte compression marker> <4-byte checksum>
//
// The checksum is a builtin block checksum over (payload + compression marker),
// context-modified, by default by the record's absolute file offset (see
// ChecksumModifierForContext / ComputeBuiltinChecksumWithLastByte in
// table/format.h), so that an identical payload at a different offset gets a
// different stored checksum. A relocation file uses the value's stable
// identity as the context instead (see SimpleGen2ChecksumContext). The payload
// holds the stored bytes as given by the writer: raw value bytes, or value
// bytes compressed with the type in the compression marker. The read functions
// in this file return the stored bytes. The caller decompresses them when the
// marker is not kNoCompression.
//
// This format is deliberately decoupled from any particular file type: the same
// record shape is read out of SST files (embedded blobs) and is intended to be
// reused by other blob-bearing files. The only file-type-specific inputs are
// the byte source (a RandomAccessFileReader) and the checksum inputs (checksum
// type and SimpleGen2ChecksumContext), both passed in by the caller.
inline constexpr size_t kSimpleGen2BlobTrailerSize = 5;

// Chunk size for streaming the record of one stored value (in a normal blob
// file, also the record header and the user key): 256 KB. The size is a choice,
// not a measurement. Indirect blob GC streams only records that are too large
// for one batch read, so a streamed record takes a few chunk reads instead of
// many small ones. The cost is memory: each stream uses one chunk buffer.
// Memory use does not depend on the size of the record.
inline constexpr size_t kBlobRelocationStreamChunkSize = 256 * 1024;

// Receives each chunk of a streamed value. The Slice is valid only during the
// call. The consumer's output is valid only if the stream returns OK.
using BlobChunkConsumer = std::function<Status(const Slice&)>;

// A source streams one stored payload to a consumer in chunks. When it returns
// OK, it has delivered exactly the declared payload, checked it with the
// record checks of the file it read, and set `*record_checksum` to the 4-byte
// record checksum that the new record gets (for a relocation file, see
// BlobRelocationRecordChecksum() in db/blob/blob_relocation_file.h). When the
// consumer returns an error, the source must stop at once and keep no chunk
// Slice.
using VerifiedBlobStoredSource = std::function<Status(
    const BlobChunkConsumer& consumer, uint32_t* record_checksum)>;
// Largest payload size a SimpleGen2Blob record may have. It is UINT32_MAX, the
// 32-bit value size limit of the table format, or less when size_t cannot hold
// the payload plus the trailer. Writers and readers reject larger sizes.
inline constexpr uint64_t kMaxSimpleGen2BlobPayloadSize =
    std::numeric_limits<size_t>::max() - kSimpleGen2BlobTrailerSize <
            std::numeric_limits<uint32_t>::max()
        ? std::numeric_limits<size_t>::max() - kSimpleGen2BlobTrailerSize
        : std::numeric_limits<uint32_t>::max();

// Cache key for the SimpleGen2Blob record at byte `record_offset` within a file
// whose base cache key is `base_cache_key`. Delegates to the shared
// OffsetableCacheKey::WithOffsetForMinSizeRecord scheme -- the exact same
// scheme block-based SST data blocks use via BlockBasedTable::GetCacheKey --
// which is valid because a SimpleGen2Blob record always carries a >= 5-byte
// trailer. As a result the cache key is collision-free with the file's data
// blocks even when the blob cache and block cache are the same cache, with no
// separately maintained algorithm to drift out of sync.
inline CacheKey GetSimpleGen2BlobCacheKey(
    const OffsetableCacheKey& base_cache_key, uint64_t record_offset) {
  return base_cache_key.WithOffsetForMinSizeRecord(record_offset);
}

// Reads a SimpleGen2Blob record of `record_size` bytes (which must equal
// `payload_size + kSimpleGen2BlobTrailerSize`) from `file` at `record_offset`
// into `buf` (capacity >= record_size) and verifies its compression marker and,
// when read_options.verify_checksums is set, its context-modified checksum.
//
// `checksum_type` and `base_context_checksum` are the file's checksum context
// (e.g. from the SST footer). `expected_compression` is the compression type
// the caller expects the record to carry (from the blob index); it must match
// the record's marker.
//
// On success, buf[0, payload_size) holds the verified stored payload. The
// caller decompresses it when the marker is not kNoCompression.
Status ReadAndVerifySimpleGen2BlobRecord(
    const ReadOptions& read_options, RandomAccessFileReader* file,
    uint64_t record_offset, size_t payload_size, size_t record_size,
    ChecksumType checksum_type, uint32_t base_context_checksum,
    CompressionType expected_compression, char* buf);

// Reads a byte sub-range [range_offset, range_offset + range_length) of an
// *uncompressed* SimpleGen2Blob payload directly into `buf` (capacity >=
// range_length), reading only those bytes. Unlike
// ReadAndVerifySimpleGen2BlobRecord it does not read the trailer and does not
// verify the record's checksum (a strict sub-range cannot cover it); callers
// that require verification read the whole record instead. `payload_size` is
// the full payload size (from the blob index); the caller must ensure
// range_offset + range_length <= payload_size. `expected_compression` must be
// kNoCompression (a strict sub-range of a compressed payload cannot be
// decompressed in isolation).
//
// On success, buf[0, range_length) holds the requested payload bytes.
Status ReadSimpleGen2BlobRange(const ReadOptions& read_options,
                               RandomAccessFileReader* file,
                               uint64_t record_offset, size_t payload_size,
                               uint64_t range_offset, size_t range_length,
                               CompressionType expected_compression, char* buf);

// The context of one record checksum: the two inputs of
// ChecksumModifierForContext() (table/format.h). By default a record uses the
// file's base context checksum and its own file offset, so a record copied to
// another offset fails the check. A relocation file binds each record to the
// stable identity of its value instead (see "Record" in
// db/blob/blob_relocation_file.h): base = the seed of its origin, offset = its
// original offset.
struct SimpleGen2ChecksumContext {
  uint32_t base = 0;
  uint64_t offset = 0;
};

// One whole-record request in a batched SimpleGen2Blob read (see
// ReadAndVerifySimpleGen2BlobRecords). Mirrors the scalar
// ReadAndVerifySimpleGen2BlobRecord inputs, with the read bytes going into
// caller-provided `buf` (capacity >= record_size) and the per-record outcome in
// `*status`.
struct SimpleGen2RecordReadRequest {
  uint64_t record_offset = 0;
  size_t payload_size = 0;
  size_t record_size = 0;  // == payload_size + kSimpleGen2BlobTrailerSize
  CompressionType expected_compression = kNoCompression;
  char* buf = nullptr;
  Status* status = nullptr;
  // The checksum context of this record. Unset means the batch's base context
  // checksum and `record_offset`.
  std::optional<SimpleGen2ChecksumContext> checksum_context;
};

// One sub-range request in a batched SimpleGen2Blob range read (see
// ReadSimpleGen2BlobRanges). Mirrors the scalar ReadSimpleGen2BlobRange inputs.
struct SimpleGen2RangeReadRequest {
  uint64_t record_offset = 0;
  size_t payload_size = 0;
  uint64_t range_offset = 0;
  size_t range_length = 0;
  CompressionType expected_compression = kNoCompression;
  char* buf = nullptr;
  Status* status = nullptr;
};

// Batch counterpart of ReadAndVerifySimpleGen2BlobRecord: reads `num_records`
// whole records from `file` into reqs[i].buf. The records form one batch. For
// example, LazyWideColumnsBatch::MultiResolve groups its embedded reads by SST,
// and the table reader of each SST makes one batch of whole records and one
// batch of byte ranges (see ReadSimpleGen2BlobRanges). A batch is read with one
// MultiRead call, or with one plain Read when the batch needs a single file
// read. The read is made when preparing the I/O options succeeds.
// FSRandomAccessFile::MultiRead requires requests that do not overlap, so:
// - Requests that overlap, including exact duplicates (same offset and size),
//   share one file read. Each of them gets the status of that read and, on
//   success, a copy of its own bytes. Callers count read statistics per
//   request, so a request that shares a read still counts as a read.
// - Then each request that read OK is checked on its own: first its compression
//   marker, then, when read_options.verify_checksums is set, its
//   context-modified checksum.
// Per-record outcome is written to *reqs[i].status; on success reqs[i].buf[0,
// payload_size) holds the verified payload (the trailer sits unused at the
// tail). Requests may be given in any order. The comment above MultiReadGen2 in
// blob_gen2_format.cc describes the merge, the buffers and the error rules.
void ReadAndVerifySimpleGen2BlobRecords(const ReadOptions& read_options,
                                        RandomAccessFileReader* file,
                                        ChecksumType checksum_type,
                                        uint32_t base_context_checksum,
                                        size_t num_records,
                                        SimpleGen2RecordReadRequest* reqs);

// Batch counterpart of ReadSimpleGen2BlobRange: reads the requested sub-range
// of `num_records` *uncompressed* payloads from `file`, with no trailer read
// and no checksum check. The requests form one batch of byte ranges, as
// described at ReadAndVerifySimpleGen2BlobRecords. A valid empty range gets OK
// without I/O. The batch is read with one MultiRead call, or with one plain
// Read, as in ReadAndVerifySimpleGen2BlobRecords. The read is made only when at
// least one range needs bytes and preparing the I/O options succeeds. The
// merging of overlapping requests works as in
// ReadAndVerifySimpleGen2BlobRecords, and each request gets a copy of its own
// bytes. Per-record outcome is in *reqs[i].status; on success reqs[i].buf[0,
// range_length) holds the requested bytes. Requests may be given in any order.
void ReadSimpleGen2BlobRanges(const ReadOptions& read_options,
                              RandomAccessFileReader* file, size_t num_records,
                              SimpleGen2RangeReadRequest* reqs);

// Holds the bytes that ReadCoalescedRanges() results point into.
struct CoalescedReadBuffers {
  std::unique_ptr<char[]> buffer;
  AlignedBuffer direct_io_buffer;
};

// Reads `num_ranges` byte ranges of `file` with one MultiRead. The ranges are
// sorted by offset.
//   - Merging: with `coalesce_bytes` > 0, a range whose gap (the bytes between
//     it and the end of the previous read) is at most `coalesce_bytes` joins
//     that read, while the read stays at most `max_read_bytes`.
//   - Buffer limit: reads are issued in offset order while their buffer bytes
//     (direct-I/O alignment included) stay at most `max_total_bytes`. The first
//     read is always issued. The ranges of later reads get Incomplete, and the
//     caller reads them in a later call.
//   - Errors: a range that starts before the end of an earlier range (out of
//     order or overlapping), or whose end does not fit in uint64_t, fails with
//     InvalidArgument, because it is a caller error and not bad file data. If
//     the bytes of the issued reads do not fit in size_t, every range that did
//     not fail with InvalidArgument gets MemoryLimit.
// On success results[i] points into `buffers`. statuses[i] is the outcome of
// range i. `num_reads` and `read_bytes`, when set, receive the number of reads
// issued and their bytes (merged gaps included).
void ReadCoalescedRanges(const ReadOptions& read_options,
                         RandomAccessFileReader* file, uint64_t coalesce_bytes,
                         uint64_t max_read_bytes, uint64_t max_total_bytes,
                         size_t num_ranges, const uint64_t* offsets,
                         const size_t* lengths, Slice* results,
                         Status* statuses, CoalescedReadBuffers* buffers,
                         size_t* num_reads, uint64_t* read_bytes);

// Checks one whole SimpleGen2Blob record already read into memory: its size,
// its compression marker and its context-modified record checksum, with the
// record's checksum context `context` (see SimpleGen2ChecksumContext).
// `record_offset` is the record's file offset, for the error message.
Status VerifySimpleGen2BlobRecord(ChecksumType checksum_type,
                                  const SimpleGen2ChecksumContext& context,
                                  const Slice& record, size_t payload_size,
                                  uint64_t record_offset,
                                  CompressionType expected_compression,
                                  const std::string& file_name);

// Writes a SimpleGen2Blob record for `payload` at the current end of `file`.
// Appends the payload bytes followed by the 5-byte trailer (compression marker
// + context-modified builtin checksum), mirroring
// ReadAndVerifySimpleGen2BlobRecord so the on-disk record format lives in one
// module.
//
// `checksum_type` is the file's checksum type. `context` is the record's
// checksum context (see SimpleGen2ChecksumContext): for an embedded blob, the
// file's base context checksum (e.g. from the SST footer) and the record's file
// offset. `payload` is already in stored form, and `compression` is the type it
// was compressed with (kNoCompression for raw bytes). This function writes it
// as is and never compresses it.
IOStatus WriteSimpleGen2BlobRecord(WritableFileWriter* file,
                                   const WriteOptions& write_options,
                                   ChecksumType checksum_type,
                                   const SimpleGen2ChecksumContext& context,
                                   const Slice& payload,
                                   CompressionType compression);

// Like WriteSimpleGen2BlobRecord(), but writes the 4-byte `record_checksum`
// that the caller computed earlier instead of hashing `payload` again. The
// caller must have checked the payload with it (for example, indirect blob GC
// copies a checked record).
IOStatus WriteSimpleGen2BlobRecordWithChecksum(
    WritableFileWriter* file, const WriteOptions& write_options,
    const Slice& payload, CompressionType compression,
    uint32_t record_checksum);

// Reads the `payload_size` bytes at `payload_offset` in chunks of
// kBlobRelocationStreamChunkSize (256 KB), so memory use does not depend on
// the value size, gives each chunk to `consumer`, and sets `*payload_crc32c`
// to the CRC32C (crc32c::Value, not masked) of all the bytes. It checks
// nothing: the caller compares the CRC with the record checks of its file.
// The caller checks the file bounds. The consumer receives bytes before the
// check, so its output must not be published unless the caller's check
// passes.
Status StreamBlobStoredPayload(const ReadOptions& read_options,
                               RandomAccessFileReader* file,
                               uint64_t payload_offset, uint64_t payload_size,
                               const BlobChunkConsumer& consumer,
                               uint32_t* payload_crc32c);

// Writes a record from a verified source without holding the whole payload in
// memory: the payload chunks, then the trailer (`compression` and the record
// checksum that the source returns). If the source fails, or delivers too few
// or too many bytes, the function returns an error and the partial file must
// not be published.
Status WriteSimpleGen2BlobRecordStream(WritableFileWriter* file,
                                       const WriteOptions& write_options,
                                       uint64_t payload_size,
                                       CompressionType compression,
                                       const VerifiedBlobStoredSource& source);

}  // namespace ROCKSDB_NAMESPACE
