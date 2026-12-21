//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/blob/blob_index.h"
#include "db/blog/blog_format.h"
#include "db/blog/blog_reader.h"
#include "db/dbformat.h"
#include "db/log_reader.h"
#include "db/wal_reader.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/wide_columns.h"
#include "test_util/sync_point.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {

class BlobIndex;
class BlogFileReader;
class CompressionManager;
class Decompressor;
class SequentialFileReader;
class StreamingUncompress;
class WriteBatch;
struct WalBlobReference;

// The blob records of one blob preamble of a blog-format WAL
// (blob_direct_write_v2), as retained by a WAL reader
// (WalReader::SetRetainPreambleBlobs()): each payload as written, possibly
// compressed, with its file offset.
class BlogPreambleBlobs {
 public:
  bool empty() const { return records_.empty(); }
  void Clear();
  // `payload_offset` must exceed that of every record added since Clear().
  // `payload` is kept only with kPayloads.
  void Add(uint64_t payload_offset, CompressionType compression_type,
           const Slice& payload, WalBlobRetention retention);
  // Finds the record whose payload starts at `payload_offset` and is
  // `payload_size` bytes long, as a BlobIndex into the WAL names it. Sets
  // `*payload` and `*compression_type` if non-null; `payload` needs
  // kPayloads.
  bool Find(uint64_t payload_offset, uint64_t payload_size, Slice* payload,
            CompressionType* compression_type) const;

 private:
  struct Record {
    uint64_t payload_offset;
    size_t data_offset;
    size_t size;
    CompressionType compression_type;
  };
  std::vector<Record> records_;
  // Payloads, concatenated.
  std::string data_;
};

// Checks the blob compression manager that a WAL declares
// (GetWalBlobCompressionManager()) and, if `decompressor` is not null, sets
// `*decompressor` to the decompressor of the WAL's blob records (null if the
// WAL declares none).
using WalBlobDecompressorGetter = std::function<Status(Decompressor**)>;

// The WalBlobDecompressorGetter of the WAL that `reader` reads, named
// `wal_name` in errors; `reader` must outlive it. Copies share the
// decompressor, created at the first call that asks for it.
WalBlobDecompressorGetter NewWalBlobDecompressorGetter(const WalReader& reader,
                                                       std::string wal_name);

// Sets *value to the value of `blob_index`, a BlobIndex into WAL `wal_number`,
// from `blobs`, the records of the preamble before the batch holding it.
// Calls `get_decompressor` (if not null) for every value it sets, compressed
// or not, and returns its error; decompresses with the decompressor it
// returns. Corruption if no record of `blobs` matches, or the record is
// compressed and there is no decompressor. With a null `value`, only checks
// that a record matches.
Status GetWalBlobValue(uint64_t wal_number, const BlobIndex& blob_index,
                       const BlogPreambleBlobs& blobs,
                       const WalBlobDecompressorGetter& get_decompressor,
                       std::string* value);

// Sets `*manager` (if not null) to the manager that decodes the blob records
// of `file_name`, a blog-format WAL or WAL-backed blob file whose header
// declares `declared_name` as its BlobCompressionCompatibilityName: null if
// it declares none, the built-in manager if it declares that one. Any other
// name returns NotSupported: blob_direct_write_v2 compresses blob records
// with the built-in manager only.
Status GetWalBlobCompressionManager(
    const Slice& declared_name, const std::string& file_name,
    std::shared_ptr<CompressionManager>* manager);

// Whether `blob_index` is a reference to WAL `wal_number`.
inline bool NamesWal(const BlobIndex& blob_index, uint64_t wal_number) {
  return !blob_index.IsInlined() && !blob_index.HasTTL() &&
         blob_index.file_number() == wal_number;
}

// Decodes the wide-column entity `entity` in full into `columns` and
// `blob_columns` if it has blob columns, else leaves both empty. An entity
// that does not decode in full (non-OK status) has no blob references.
Status DecodeEntityBlobColumns(
    const Slice& entity, WideColumns* columns,
    std::vector<std::pair<size_t, BlobIndex>>* blob_columns);

// Whether the WriteBatch record `record`, read from WAL `wal_number`, holds a
// BlobIndex or an entity blob column naming the WAL. Values that do not
// decode are not references.
bool BatchReferencesWal(const Slice& record, uint64_t wal_number);

// Classifies, before it is replayed, each entry of the WriteBatch record
// `record` read from WAL `wal_number` whose column family `replays` accepts.
// Sets `*references` to the entries with a reference to the WAL, each
// resolved against `blobs`, the records of the preamble before the batch (see
// GetWalBlobValue(); all resolve if null). Entries that do not reference the
// WAL are replayed as written. With `reject_foreign`, a decoded reference to
// any other file (blob direct write data) fails the call with NotSupported. A
// record that does not decode is left to its consumer.
Status ClassifyWalBlobReferences(const Slice& record, uint64_t wal_number,
                                 const BlogPreambleBlobs* blobs,
                                 bool reject_foreign,
                                 const std::function<bool(uint32_t)>& replays,
                                 std::vector<WalBlobReference>* references);

// Resolves the references of `batch`, read from WAL `wal_number`, to the
// WAL: its BlobIndex entries and entity blob columns that name the WAL.
// Values that do not decode are not references. Sets `*references_wal`
// to whether there are any; without any, leaves `*expanded` alone.
// Otherwise sets `*expanded` to the batch with each reference's value taken
// from `blobs`, the records of the preamble before `batch` (see
// GetWalBlobValue()): a BlobIndex becomes a Put, an entity's blob columns
// become inline columns. A reference that no record resolves fails the call
// with Corruption; an error of `get_decompressor` is returned unchanged.
// Everything else, including references to other files (blob files of BDW v1
// or the stacked BlobDB), is copied.
Status ResolveWalBlobReferences(
    const WriteBatch& batch, uint64_t wal_number,
    const BlogPreambleBlobs& blobs,
    const WalBlobDecompressorGetter& get_decompressor, WriteBatch* expanded,
    bool* references_wal);

// WalReader implementation for the blog WAL format. Owns the file framing
// reader plus all WAL-level record semantics (header properties, predecessor
// verification, timestamp sizes, decompression, tail handling).
class BlogWalReader final : public WalReader {
 public:
  // `initial_data` holds bytes already read from `file` (e.g. by a factory
  // peeking at the file magic); it is replayed before reading further.
  explicit BlogWalReader(
      std::unique_ptr<SequentialFileReader>&& file, std::string&& initial_data,
      log::Reader::Reporter* reporter, bool checksum, uint64_t log_number,
      bool track_and_verify_wals, bool stop_replay_for_corruption,
      uint64_t min_wal_number_to_keep,
      const PredecessorWALInfo& observed_predecessor_wal_info, bool tailing);
  ~BlogWalReader() override;

  using WalReader::ReadRecord;
  bool ReadRecord(Slice* record, std::string* scratch,
                  WALRecoveryMode wal_recovery_mode,
                  uint64_t* record_checksum) override;
  void UnmarkEOF() override;
  bool IsCompressedAndEmptyFile() override;
  const UnorderedMap<uint32_t, size_t>& GetRecordedTimestampSize()
      const override;
  uint64_t GetVerificationSize(uint64_t physical_file_size) const override;
  uint64_t LastRecordOffset() override;
  bool IsEOF() override;
  uint64_t GetLogNumber() const override;
  log::Reader::Reporter* GetReporter() const override;
  Slice GetBlobCompressionCompatibilityName() const override {
    return blob_compression_compatibility_name_;
  }
  void SetRetainPreambleBlobs(WalBlobRetention retention) override {
    TEST_SYNC_POINT_CALLBACK("BlogWalReader::SetRetainPreambleBlobs",
                             &retention);
    blob_retention_ = retention;
  }
  const BlogPreambleBlobs* GetPreambleBlobs() const override {
    return blob_retention_ != WalBlobRetention::kNone ? &preamble_blobs_
                                                      : nullptr;
  }
  bool HasReadBlobRecords() const override { return read_blob_records_; }
  Slice GetFileIdentity() const override { return file_identity_; }
  uint8_t GetSchemaVersion() const override { return schema_version_; }

 private:
  // Outcome requested by a record handler: stop replay (ReadRecord returns
  // false), keep scanning for the next record, retry the failed record with
  // fresh input, or deliver the current record (record-type readers only).
  enum class RecoveryAction { kStop, kContinue, kDeliver, kRetry };

  bool EnsureHeaderRead(WALRecoveryMode wal_recovery_mode);
  // Applies the recovery policy to a failed BlogFileReader::ReadRecord():
  // kContinue resumes past damage, kRetry re-reads it, kStop ends this call.
  RecoveryAction HandleReadFailure(WALRecoveryMode wal_recovery_mode,
                                   const Status& status, bool allow_retry);
  Status ScanForNextRecordBoundary();
  // True when a failed read lies in a footer record: inside a record whose
  // authenticated prefix names a footer type, or, after an accepted footer
  // record, a missing or damaged record of ours. Bytes with no escape sequence
  // of ours, such as trailing bytes after the locator, are not footer damage.
  bool FailureInFooter(const Status& status) const;
  // Ends replay at damage confined to footer records, in every recovery mode.
  void HandleUnsealedFooter(const Status& status, size_t bytes);
  void HandleIncompleteTail(WALRecoveryMode wal_recovery_mode,
                            const Status& status, size_t bytes);
  RecoveryAction HandleUnreadableRecord(WALRecoveryMode wal_recovery_mode,
                                        const Status& status,
                                        BlogReadFailureStage failure_stage,
                                        size_t bytes);
  void HandleUnsupportedRecord(const Status& status, size_t bytes);
  RecoveryAction HandleUnexpectedType(WALRecoveryMode wal_recovery_mode,
                                      size_t bytes);
  // For an intact record whose payload cannot be decompressed.
  RecoveryAction HandleUndecodableRecord(WALRecoveryMode wal_recovery_mode,
                                         const Status& status, size_t bytes);
  // Decode a user-defined timestamp-size record into recorded_cf_to_ts_sz_.
  // Never delivers.
  void ReadUserDefinedTimeStampRecord(const Slice& record);
  // Consume a footer record: stash index/properties/checksum-info for the
  // locator cross-check; on the locator, verify and seal the file.
  // Never delivers.
  RecoveryAction ReadFooterRecord(BlogRecordType record_type,
                                  const Slice& record, uint64_t record_offset);
  // Decode a streaming-compressed WriteBatch into *record for delivery.
  RecoveryAction ReadStreamingCompressedRecord(
      Slice* record, WALRecoveryMode wal_recovery_mode);
  // Decode a block-compressed WriteBatch into *record for delivery.
  RecoveryAction ReadCompressedRecord(Slice* record,
                                      CompressionType compression_type,
                                      WALRecoveryMode wal_recovery_mode);
  // Returns true if the scan itself failed. Reporters keep the first status
  // they are given, so the scan failure must be reported first.
  bool ReportScanFailureThenCorruption(const Status& scan_status,
                                       const Status& status, size_t bytes);
  // True when this file is recycled and no record of ours was identified at
  // the failure point, so the bytes may belong to a previous incarnation.
  bool LooksLikeRecycledStaleTail(BlogReadFailureStage failure_stage) const;
  // A header the file ends inside of is an empty WAL in every mode, like a
  // 0-byte WAL: nothing is reported. Other failures stop every mode.
  void ReportHeaderFailure(const Status& status);
  void ReportCorruption(size_t bytes, const char* reason,
                        uint64_t log_number = kMaxSequenceNumber);
  // Corruption, which paranoid_checks=false and kSkipAnyCorruptedRecords
  // suppress.
  void ReportDrop(size_t bytes, const Status& reason,
                  uint64_t log_number = kMaxSequenceNumber);
  // A torn tail, reported through the Corruption channel as
  // Status::Corruption (as legacy WALs report them) with the original message.
  // `torn` must be the reader's internal Incomplete status.
  void ReportTornTail(size_t bytes, const Status& torn);
  // Unsupported format or I/O failure. I/O failures are truncated under
  // kSkipAnyCorruptedRecords or with paranoid_checks=false (like legacy
  // WALs); unsupported formats fail the open in every mode.
  void ReportUnrecoverable(size_t bytes, const Status& reason,
                           uint64_t log_number = kMaxSequenceNumber);
  // Loss the active mode accepts: logged, never fails the open. `context`
  // says why the loss is tolerated.
  void ReportToleratedDrop(size_t bytes, const Status& reason,
                           const char* context);

  log::Reader::Reporter* const reporter_;
  const uint64_t log_number_;
  const bool track_and_verify_wals_;
  const bool stop_replay_for_corruption_;
  const bool tailing_;
  const bool checksum_;
  const uint64_t min_wal_number_to_keep_;
  PredecessorWALInfo observed_predecessor_wal_info_;
  std::unique_ptr<BlogFileReader> blog_reader_;
  std::shared_ptr<Decompressor> decompressor_;
  bool header_read_ = false;
  bool recycled_ = false;
  WalBlobRetention blob_retention_ = WalBlobRetention::kNone;
  bool read_blob_records_ = false;
  bool batch_delivered_ = false;
  // End of input as of the last read, reported by IsEOF(). UnmarkEOF(), or
  // the next ReadRecord(), resumes where that read stopped.
  bool eof_ = false;
  // Terminal: a failed read leaves the file position unknown.
  bool read_error_ = false;
  bool header_rejected_ = false;
  uint64_t last_record_offset_ = 0;
  bool first_record_read_ = false;
  bool footer_started_ = false;
  bool footer_complete_ = false;
  // Set once a streamed record may be missing, after which later streamed
  // records in this file cannot be decoded correctly.
  bool streaming_broken_ = false;
  std::vector<std::pair<uint64_t, BlogRecordType>> footer_records_;
  UnorderedMap<uint32_t, size_t> recorded_cf_to_ts_sz_;
  // Set from the header once it is accepted.
  std::string blob_compression_compatibility_name_;
  std::string file_identity_;
  uint8_t schema_version_ = 0;
  std::string uncompressed_record_;
  // Set when the header declares cross-record streaming compression.
  std::unique_ptr<StreamingUncompress> streaming_uncompress_;
  std::unique_ptr<char[]> streaming_uncompress_chunk_;
  // Blob records read since the last delivered WriteBatch record or blob
  // preamble start, per blob_retention_.
  BlogPreambleBlobs preamble_blobs_;
};

}  // namespace ROCKSDB_NAMESPACE
