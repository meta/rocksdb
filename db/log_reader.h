//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>

#include "db/log_format.h"
#include "file/sequence_file_reader.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/compression.h"
#include "util/hash_containers.h"
#include "util/udt_util.h"
#include "util/xxhash.h"

namespace ROCKSDB_NAMESPACE {
class Logger;

namespace log {

/**
 * Reader is a general purpose log stream reader implementation. The actual job
 * of reading from the device is implemented by the SequentialFile interface.
 *
 * Please see Writer for details on the file and record layout.
 */
class Reader {
 public:
  // Interface for reporting errors.
  class Reporter {
   public:
    virtual ~Reporter();

    // Some corruption was detected.  "size" is the approximate number
    // of bytes dropped due to the corruption.
    virtual void Corruption(size_t bytes, const Status& status,
                            uint64_t log_number = kMaxSequenceNumber) = 0;

    virtual void OldLogRecord(size_t /*bytes*/) {}
  };

  // Create a reader that will return log records from "*file".
  // "*file" must remain live while this Reader is in use.
  //
  // If "reporter" is non-nullptr, it is notified whenever some data is
  // dropped due to a detected corruption.  "*reporter" must remain
  // live while this Reader is in use.
  //
  // If "checksum" is true, verify checksums if available.
  // TODO(hx235): separate WAL related parameters from general `Reader`
  // parameters
  Reader(std::shared_ptr<Logger> info_log,
         std::unique_ptr<SequentialFileReader>&& file, Reporter* reporter,
         bool checksum, uint64_t log_num, bool track_and_verify_wals = false,
         bool stop_replay_for_corruption = false,
         uint64_t min_wal_number_to_keep = std::numeric_limits<uint64_t>::max(),
         const PredecessorWALInfo& observed_predecessor_wal_info =
             PredecessorWALInfo());
  // No copying allowed
  Reader(const Reader&) = delete;
  void operator=(const Reader&) = delete;
  Reader(Reader&&) = delete;
  void operator=(Reader&&) = delete;

  virtual ~Reader();

  // Read the next record into *record.  Returns true if read
  // successfully, false if we hit end of the input.  May use
  // "*scratch" as temporary storage. The contents filled in *record
  // will only be valid until the next mutating operation on this
  // reader or the next mutation to *scratch.
  // If record_checksum is not nullptr, then this function will calculate the
  // checksum of the record read and set record_checksum to it. The checksum is
  // calculated from the original buffers that contain the contents of the
  // record.
  virtual bool ReadRecord(Slice* record, std::string* scratch,
                          WALRecoveryMode wal_recovery_mode =
                              WALRecoveryMode::kTolerateCorruptedTailRecords,
                          uint64_t* record_checksum = nullptr);

  // Return the recorded user-defined timestamp size that have been read so
  // far. This only applies to WAL logs.
  const UnorderedMap<uint32_t, size_t>& GetRecordedTimestampSize() const {
    return recorded_cf_to_ts_sz_;
  }

  // Returns the physical offset of the last record returned by ReadRecord.
  //
  // Undefined before the first call to ReadRecord.
  uint64_t LastRecordOffset();

  // Returns the first physical offset after the last record returned by
  // ReadRecord, or zero before first call to ReadRecord. This can also be
  // thought of as the "current" position in processing the file bytes.
  uint64_t LastRecordEnd();

  // returns true if the reader has encountered an eof condition.
  bool IsEOF() { return eof_; }

  // returns true if the reader has encountered read error.
  bool hasReadError() const { return read_error_; }

  // when we know more data has been written to the file. we can use this
  // function to force the reader to look again in the file.
  // Also aligns the file position indicator to the start of the next block
  // by reading the rest of the data from the EOF position to the end of the
  // block that was partially read.
  virtual void UnmarkEOF();

  SequentialFileReader* file() { return file_.get(); }

  Reporter* GetReporter() const { return reporter_; }

  uint64_t GetLogNumber() const { return log_number_; }

  size_t GetReadOffset() const {
    return static_cast<size_t>(end_of_buffer_offset_);
  }

  bool IsCompressedAndEmptyFile() {
    return !first_record_read_ && compression_type_record_read_;
  }

  // Returns true once a record in the recyclable format has been read.
  bool IsRecycled() const { return recycled_; }

  // Returns true when ReadRecord stopped at a record from a previous use of
  // the log, in any mode that stops there.
  bool StoppedAtOldRecord() const { return stopped_at_old_record_; }

  // Returns true when a report may have dropped a record of this log: every
  // report except a dropped block remainder that holds no recyclable header
  // naming this log past its first byte.
  bool MayHaveDroppedOwnRecord() const { return may_have_dropped_own_record_; }

  // Returns true when ReadRecord stopped at bytes that were not a clean EOF,
  // such as a truncated record or a stale recycled-file tail.
  bool WALRecoveryStoppedBeforeEndOfFile() const {
    return wal_recovery_stopped_before_end_of_file_;
  }

  // WAL index (LSN) accessors. See db/log_writer.h for the format.
  //
  // wal_index extracted from the most recently returned logical record. Zero
  // if that record did not carry one, so this is per-record state: a file may
  // hold both indexed and non-indexed records.
  uint64_t GetLastReadWALIndex() const { return last_read_wal_index_; }

  // Whether a WAL index marker record has been consumed so far. The writer
  // emits it first, so after the first ReadRecord returns this already tells
  // whether the file claims to carry indices, before its data is consumed.
  bool SawWALIndexMarker() const { return saw_wal_index_marker_; }

  // Highest wal_index covered by any valid void record read so far, or zero
  // if no void record has been read.
  uint64_t GetMaxVoidWALIndexHi() const { return max_void_wal_index_hi_; }

  // Returns whether any valid void record read so far covers `wal_index`.
  // A merge asks this at every hole, which the high-water mark above cannot
  // answer.
  bool IsWALIndexVoidCovered(uint64_t wal_index) const {
    for (const auto& [lo, hi] : wal_index_void_ranges_) {
      if (wal_index >= lo && wal_index <= hi) {
        return true;
      }
    }
    return false;
  }

  // Highest progress bound asserted by any valid progress record read so far,
  // or zero if none was read. Below the bound nothing is still coming from
  // this file.
  uint64_t GetWALIndexProgressBound() const {
    return last_progress_bound_read_;
  }

  // Predecessor span attested by this file's head, if one was read: the
  // first, naming the lowest WAL, when the head attests several.
  bool HasWALIndexPredecessorSpan() const { return has_predecessor_span_; }
  bool GetWALIndexPredecessorSpan(uint64_t* predecessor_wal_number,
                                  uint64_t* first_wal_index,
                                  uint64_t* last_wal_index) const {
    if (!has_predecessor_span_) {
      return false;
    }
    *predecessor_wal_number = predecessor_span_wal_;
    *first_wal_index = predecessor_span_first_;
    *last_wal_index = predecessor_span_last_;
    return true;
  }
  // Every span after the first, as {wal_number, first, last}, in the
  // ascending WAL order the head must give them in. A WAL that opened at
  // fewer partitions than wrote its predecessors attests each folded chain.
  const std::vector<std::array<uint64_t, 3>>&
  GetFurtherWALIndexPredecessorSpans() const {
    return further_predecessor_spans_;
  }

  // Returns whether a supersession record in this reader's WAL makes the
  // identified record obsolete. Supersession is open-ended in wal_index but
  // applies only to the WAL named by the record.
  bool IsWALIndexSuperseded(uint64_t wal_number, uint64_t wal_index) const {
    const auto it = first_superseded_wal_indices_.find(wal_number);
    return it != first_superseded_wal_indices_.end() && wal_index >= it->second;
  }

  // First wal_index superseded in `wal_number`, or zero if none was declared.
  uint64_t GetFirstSupersededWALIndex(uint64_t wal_number) const {
    const auto it = first_superseded_wal_indices_.find(wal_number);
    return it == first_superseded_wal_indices_.end() ? 0 : it->second;
  }

  // Whether a supersession record was read after a data or progress record.
  // Such a record is reported and dropped, so it supersedes nothing, and a
  // replay that already applied the records it names cannot honor it.
  bool SawMisplacedWALIndexSupersession() const {
    return saw_misplaced_supersession_;
  }

 protected:
  std::shared_ptr<Logger> info_log_;
  const std::unique_ptr<SequentialFileReader> file_;
  Reporter* const reporter_;
  bool const checksum_;
  char* const backing_store_;

  // Internal state variables used for reading records
  Slice buffer_;
  bool eof_;         // Last Read() indicated EOF by returning < kBlockSize
  bool read_error_;  // Error occurred while reading from file

  // Offset of the file position indicator within the last block when an
  // EOF was detected.
  size_t eof_offset_;

  // Offset of the last record returned by ReadRecord.
  uint64_t last_record_offset_;
  // Offset of the first location past the end of buffer_.
  uint64_t end_of_buffer_offset_;

  // which log number this is
  uint64_t const log_number_;

  // See `Options::track_and_verify_wals`
  bool track_and_verify_wals_;
  // Below variables are used for WAL verification
  // TODO(hx235): To revise `stop_replay_for_corruption_` inside `LogReader`
  // since we have `observed_predecessor_wal_info_` to verify against the
  // `recorded_predecessor_wal_info_` recorded in current WAL. If there is no
  // WAL hole, we can revise `stop_replay_for_corruption_` to be false.
  bool stop_replay_for_corruption_;
  uint64_t min_wal_number_to_keep_;
  PredecessorWALInfo observed_predecessor_wal_info_;

  // Whether this is a recycled log file
  bool recycled_;

  // Whether the first record has been read or not.
  bool first_record_read_;
  bool wal_recovery_stopped_before_end_of_file_ = false;
  bool stopped_at_old_record_ = false;
  // Set by ReadPhysicalRecord when the bytes it just dropped hold no header of
  // this log; consumed by the report of that drop.
  bool drop_holds_no_own_header_ = false;
  bool may_have_dropped_own_record_ = false;
  // Type of compression used
  CompressionType compression_type_;
  // Track whether the compression type record has been read or not.
  bool compression_type_record_read_;
  std::unique_ptr<StreamingUncompress> uncompress_;
  // Reusable uncompressed output buffer
  std::unique_ptr<char[]> uncompressed_buffer_;
  // Reusable uncompressed record
  std::string uncompressed_record_;
  // Used for stream hashing fragment content in ReadRecord()
  XXH3_state_t* hash_state_;
  // Used for stream hashing uncompressed buffer in ReadPhysicalRecord()
  XXH3_state_t* uncompress_hash_state_;

  // The recorded user-defined timestamp sizes that have been read so far. This
  // is only for WAL logs.
  UnorderedMap<uint32_t, size_t> recorded_cf_to_ts_sz_;

  // WAL index (LSN) state. See db/log_writer.h.
  //
  // Declaration order here is deliberate: the word-sized members are grouped
  // ahead of the flags so the flags pack together instead of each one forcing
  // seven bytes of padding between two uint64_ts.
  //
  // wal_index extracted from the most recent logical record.
  uint64_t last_read_wal_index_ = 0;
  // Highest `hi` of any valid void range read so far. Tracked separately
  // because a void record deliberately leaves last_read_wal_index_ alone.
  uint64_t max_void_wal_index_hi_ = 0;
  // Highest data index or void lower bound read so far. A void range may not
  // start at or below this mark: it would trail behind data the merge has
  // already passed, hence be invisible when the merge decides the hole.
  uint64_t wal_index_order_mark_ = 0;
  // Highest progress bound asserted so far, or zero when no valid progress
  // record has been read. A nonzero bound also proves the head is complete:
  // supersessions and spans must precede the first progress record.
  uint64_t last_progress_bound_read_ = 0;
  // Predecessor span attested by this file's head, if one was read. Valid
  // only when has_predecessor_span_ below is set.
  uint64_t predecessor_span_wal_ = 0;
  uint64_t predecessor_span_first_ = 0;
  uint64_t predecessor_span_last_ = 0;
  // Spans read after the first; see GetFurtherWALIndexPredecessorSpans().
  std::vector<std::array<uint64_t, 3>> further_predecessor_spans_;
  // Valid void ranges read so far, in file order. Covers are order-constrained
  // (see log_format.h), so ranges arrive lo-ordered in a well-formed file.
  std::vector<std::pair<uint64_t, uint64_t>> wal_index_void_ranges_;
  // Lowest open-ended supersession boundary declared for each older WAL.
  UnorderedMap<uint64_t, uint64_t> first_superseded_wal_indices_;
  // Whether a WAL index marker record has been consumed. Set by both
  // logical-reader implementations; never cleared.
  bool saw_wal_index_marker_ = false;
  // Whether this file's head attested a predecessor span.
  bool has_predecessor_span_ = false;
  // Whether a supersession record followed a data or progress record.
  bool saw_misplaced_supersession_ = false;

  // Extend record types with the following special values
  enum : uint8_t {
    kEof = kMaxRecordType + 1,
    // Returned whenever we find an invalid physical record.
    // Currently there are three situations in which this happens:
    // * The record has an invalid CRC (ReadPhysicalRecord reports a drop)
    // * The record is a 0-length record (No drop is reported)
    kBadRecord = kMaxRecordType + 2,
    // Returned when we fail to read a valid header.
    kBadHeader = kMaxRecordType + 3,
    // Returned when we read an old record from a previous user of the log.
    kOldRecord = kMaxRecordType + 4,
    // Returned when we get a bad record length
    kBadRecordLen = kMaxRecordType + 5,
    // Returned when we get a bad record checksum
    kBadRecordChecksum = kMaxRecordType + 6,
  };

  // Return type, or one of the preceding special values
  // If WAL compression is enabled, fragment_checksum is the checksum of the
  // fragment computed from the original buffer containing uncompressed
  // fragment.
  uint8_t ReadPhysicalRecord(Slice* result, size_t* drop_size,
                             uint64_t* fragment_checksum = nullptr);

  // Read some more
  bool ReadMore(size_t* drop_size, uint8_t* error);

  void UnmarkEOFInternal();

  // Reports dropped bytes to the reporter.
  // buffer_ must be updated to remove the dropped bytes prior to invocation.
  // Reports a fragmented record whose fragments disagree on carrying a WAL
  // index as corrupt and discards it.
  void DropInconsistentFragmentedRecord(std::string* fragments,
                                        const Slice& fragment);
  void ReportCorruption(size_t bytes, const char* reason,
                        uint64_t log_number = kMaxSequenceNumber);
  void ReportDrop(size_t bytes, const Status& reason,
                  uint64_t log_number = kMaxSequenceNumber);
  void ReportOldLogRecord(size_t bytes);
  // Whether `bytes` holds a recyclable record header naming this log.
  bool HoldsOwnRecyclableHeader(const Slice& bytes) const;

  void InitCompression(const CompressionTypeRecord& compression_record);

  Status UpdateRecordedTimestampSize(
      const std::vector<std::pair<uint32_t, size_t>>& cf_to_ts_sz);

  void MaybeVerifyPredecessorWALInfo(
      WALRecoveryMode wal_recovery_mode, Slice fragment,
      const PredecessorWALInfo& recorded_predecessor_wal_info);

  // If this record carries a WAL index, extract it into last_read_wal_index_,
  // strip it from *record, and recompute *record_checksum over the stripped
  // payload (when non-null). Reports a corruption if the record is too short
  // to hold an index.
  void MaybeStripAndVerifyWALIndex(bool record_has_wal_index, Slice* record,
                                   uint64_t* record_checksum);

  // Validates a void record, enforces its order against the mark above, and
  // folds it into the void ranges. Shared by both logical-reader
  // implementations.
  void DecodeWALIndexVoidRecord(const Slice& fragment);

  // Validates an open-ended supersession record, enforces its head position
  // (before the first data record and the first progress record), and folds
  // its lower bound into the bearer-scoped supersession state. Shared by both
  // reader implementations.
  void DecodeWALIndexSupersessionRecord(const Slice& fragment);

  // Validates a progress record and folds its bound into the progress mark.
  // Shared by both reader implementations.
  void DecodeWALIndexProgressRecord(const Slice& fragment);

  // Validates a predecessor span record, enforces its head position like a
  // supersession, and records the attested span. Shared by both reader
  // implementations.
  void DecodeWALIndexPredecessorSpanRecord(const Slice& fragment);
};

class FragmentBufferedReader : public Reader {
 public:
  FragmentBufferedReader(std::shared_ptr<Logger> info_log,
                         std::unique_ptr<SequentialFileReader>&& _file,
                         Reporter* reporter, bool checksum, uint64_t log_num)
      : Reader(info_log, std::move(_file), reporter, checksum, log_num,
               false /*verify_and_track_wals*/,
               false /*stop_replay_for_corruption*/,
               std::numeric_limits<uint64_t>::max() /*min_wal_number_to_keep*/,
               PredecessorWALInfo() /*observed_predecessor_wal_info*/),
        fragments_(),
        in_fragmented_record_(false),
        fragmented_record_has_wal_index_(false) {}
  ~FragmentBufferedReader() override {}
  bool ReadRecord(Slice* record, std::string* scratch,
                  WALRecoveryMode wal_recovery_mode =
                      WALRecoveryMode::kTolerateCorruptedTailRecords,
                  uint64_t* record_checksum = nullptr) override;
  void UnmarkEOF() override;

  // Makes a new reader read on from `offset`, as if it had read the file up to
  // `offset` and found EOF there. `offset` must be the end of a record in the
  // file, and the caller must have skipped file() to `offset`. Call it before
  // the first ReadRecord(). The first read completes the block that holds
  // `offset`, as UnmarkEOF() does after an EOF in the middle of a block.
  void StartAtRecordEnd(uint64_t offset);

 private:
  std::string fragments_;
  bool in_fragmented_record_;
  bool fragmented_record_has_wal_index_;

  bool TryReadFragment(Slice* result, size_t* drop_size,
                       uint8_t* fragment_type_or_err);

  bool TryReadMore(size_t* drop_size, uint8_t* error);

  // No copy allowed
  FragmentBufferedReader(const FragmentBufferedReader&) = delete;
  void operator=(const FragmentBufferedReader&) = delete;
  FragmentBufferedReader(FragmentBufferedReader&&) = delete;
  void operator=(FragmentBufferedReader&&) = delete;
};

}  // namespace log
}  // namespace ROCKSDB_NAMESPACE
