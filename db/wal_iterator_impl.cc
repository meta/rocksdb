//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/wal_iterator_impl.h"

#include <cinttypes>
#include <limits>

#include "db/blog_wal_reader.h"
#include "db/write_batch_internal.h"
#include "file/sequence_file_reader.h"
#include "util/defer.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

void WalRecoverySequenceTracker::Record(uint64_t wal_number,
                                        SequenceNumber start_sequence,
                                        SequenceNumber end_sequence) {
  assert(wal_number != 0);
  assert(start_sequence <= end_sequence);
  MutexLock lock(&mutex_);
  auto [it, inserted] = gaps_by_end_sequence_.emplace(
      end_sequence, WalRecoverySequenceGap{wal_number, start_sequence,
                                           end_sequence, generation_ + 1});
  if (inserted) {
    ++generation_;
  } else {
    assert(it->second.wal_number == wal_number);
    assert(it->second.start_sequence == start_sequence);
  }
}

bool WalRecoverySequenceTracker::FirstAtOrAfter(
    SequenceNumber sequence, WalRecoverySequenceGap* recovery_gap) const {
  assert(recovery_gap != nullptr);
  MutexLock lock(&mutex_);
  auto it = gaps_by_end_sequence_.lower_bound(sequence);
  if (it == gaps_by_end_sequence_.end()) {
    return false;
  }
  *recovery_gap = it->second;
  return true;
}

uint64_t WalRecoverySequenceTracker::CurrentGeneration() const {
  MutexLock lock(&mutex_);
  return generation_;
}

WalIteratorImpl::WalIteratorImpl(
    const std::string& dir, const ImmutableDBOptions* options,
    const WalIterator::ReadOptions& read_options, const EnvOptions& soptions,
    const SequenceNumber seq, std::unique_ptr<VectorWalPtr> files,
    VersionSet const* const versions, [[maybe_unused]] const bool seq_per_batch,
    const std::shared_ptr<IOTracer>& io_tracer,
    std::shared_ptr<WalRecoverySequenceTracker> recovery_sequence_tracker,
    uint64_t recovery_sequence_generation)
    : dir_(dir),
      options_(options),
      read_options_(read_options),
      soptions_(soptions),
      starting_sequence_number_(seq),
      files_(std::move(files)),
      versions_(versions),
      io_tracer_(io_tracer),
      recovery_sequence_tracker_(std::move(recovery_sequence_tracker)),
      recovery_sequence_generation_(recovery_sequence_generation),
      started_(false),
      is_valid_(false),
      current_file_index_(0),
      current_batch_seq_(0),
      current_last_seq_(0) {
  assert(files_ != nullptr);
  assert(versions_ != nullptr);
  assert(recovery_sequence_tracker_ != nullptr);
  // WalManager::GetUpdatesSince() rejects seq_per_batch before we get here, so
  // one update always consumes exactly one sequence number below.
  assert(!seq_per_batch);
  current_status_.PermitUncheckedError();  // Clear on start
  reporter_.env = options_->env;
  reporter_.info_log = options_->info_log.get();
  SeekToStartSequence(/*start_file_index=*/0, /*strict=*/false,
                      /*reseek_in_next=*/false);
}

Status WalIteratorImpl::OpenLogFile(
    const WalFile* log_file,
    std::unique_ptr<SequentialFileReader>* file_reader) {
  FileSystemPtr fs(options_->fs, io_tracer_);
  std::unique_ptr<FSSequentialFile> file;
  std::string fname;
  Status s;
  EnvOptions optimized_env_options = fs->OptimizeForLogRead(soptions_);
  if (log_file->Type() == kArchivedLogFile) {
    fname = ArchivedLogFileName(dir_, log_file->LogNumber());
    s = fs->NewSequentialFile(fname, optimized_env_options, &file, nullptr);
  } else {
    fname = LogFileName(dir_, log_file->LogNumber());
    s = fs->NewSequentialFile(fname, optimized_env_options, &file, nullptr);
    if (!s.ok()) {
      //  If cannot open file in DB directory.
      //  Try the archive dir, as it could have moved in the meanwhile.
      fname = ArchivedLogFileName(dir_, log_file->LogNumber());
      s = fs->NewSequentialFile(fname, optimized_env_options, &file, nullptr);
    }
  }
  if (s.ok()) {
    file_reader->reset(new SequentialFileReader(std::move(file), fname,
                                                io_tracer_, options_->listeners,
                                                options_->rate_limiter.get()));
    if (log_file->Type() != kArchivedLogFile) {
      (*file_reader)
          ->SetReopenOptions(options_->fs, optimized_env_options,
                             /*readahead_size=*/0, io_tracer_);
    }
  }
  return s;
}

BatchResult WalIteratorImpl::GetBatch() {
  assert(is_valid_);  //  cannot call in a non valid state.
  BatchResult result;
  result.sequence = current_batch_seq_;
  result.writeBatchPtr = std::move(current_batch_);
  return result;
}

Status WalIteratorImpl::status() { return current_status_; }

bool WalIteratorImpl::Valid() { return started_ && is_valid_; }

bool WalIteratorImpl::RestrictedRead(Slice* record) {
  // Don't read if no more complete entries to read from logs
  if (current_last_seq_ >= versions_->LastSequence()) {
    return false;
  }
  return current_log_reader_->ReadRecord(record, &scratch_);
}

bool WalIteratorImpl::TryOpenLogReader() {
  if (pending_log_reader_) {
    const WalReaderOpenState::Result result =
        pending_log_reader_->TryOpen(&current_log_reader_);
    if (result != WalReaderOpenState::Result::kReady) {
      pending_log_reader_read_error_ =
          result == WalReaderOpenState::Result::kReadError;
      return false;
    }
    pending_log_reader_.reset();
    if (current_log_reader_ != nullptr) {
      InitLogReader();
    }
  }
  return current_log_reader_ != nullptr;
}

void WalIteratorImpl::InitLogReader() {
  assert(current_log_reader_ != nullptr);
  // The values of BlobIndex entries into the WAL are in the blob records
  // before each batch; keep them to deliver the values.
  current_log_reader_->SetRetainPreambleBlobs(WalBlobRetention::kPayloads);
  get_blob_decompressor_ = nullptr;
}

Status WalIteratorImpl::MaybeExpandBlobIndexes(
    std::unique_ptr<WriteBatch>* batch) {
  assert(current_log_reader_ != nullptr);
  const BlogPreambleBlobs* blobs = current_log_reader_->GetPreambleBlobs();
  if (blobs == nullptr) {
    return Status::OK();
  }
  // The batch's references decide, not whether a blob record was read: damaged
  // or zeroed blob records (a zero run longer than kBlogMaxPaddingSize, 4
  // bytes, is reported as corruption by BlogReader rather than skipped as
  // padding) can leave a batch referencing blobs that were never retained.
  const uint64_t wal_number = current_log_reader_->GetLogNumber();
  WriteBatch expanded;
  bool references_wal = false;
  Status s = ResolveWalBlobReferences(
      **batch, wal_number, *blobs,
      [this](Decompressor** decompressor) {
        if (!get_blob_decompressor_) {
          get_blob_decompressor_ = NewWalBlobDecompressorGetter(
              *current_log_reader_,
              "WAL #" + std::to_string(current_log_reader_->GetLogNumber()));
        }
        return get_blob_decompressor_(decompressor);
      },
      &expanded, &references_wal);
  if (s.ok() && references_wal) {
    *batch = std::make_unique<WriteBatch>(std::move(expanded));
  }
  return s;
}

void WalIteratorImpl::SeekToStartSequence(uint64_t start_file_index,
                                          bool strict, bool reseek_in_next) {
  Slice record;
  started_ = false;
  is_valid_ = false;
  // Check invariant of WalIterator when SeekToStartSequence() succeeds.
  const Defer defer([this]() {
    if (is_valid_) {
      assert(current_status_.ok());
      if (starting_sequence_number_ > current_batch_seq_) {
        assert(current_batch_seq_ < current_last_seq_);
        assert(current_last_seq_ >= starting_sequence_number_);
      }
    }
  });
  if (files_->size() <= start_file_index) {
    StopBeforeRecoveryGap(/*wal_number=*/0, kMaxSequenceNumber);
    return;
  } else if (!current_status_.ok()) {
    // Already spent; see the comment on current_status_.
    return;
  }
  const size_t file_index = static_cast<size_t>(start_file_index);
  Status s;
  if (!pending_log_reader_ || pending_log_reader_read_error_ ||
      current_file_index_ != file_index) {
    current_file_index_ = file_index;
    s = OpenLogReader(files_->at(current_file_index_).get());
  }
  if (!s.ok() && !SkipMissingArchivedWal(files_->at(current_file_index_).get(),
                                         s, reseek_in_next)) {
    current_status_ = s;
    reporter_.Info(current_status_.ToString().c_str());
    return;
  }
  if (TryOpenLogReader()) {
    while (current_log_reader_ && RestrictedRead(&record)) {
      if (record.size() < WriteBatchInternal::kHeader) {
        reporter_.Corruption(record.size(),
                             Status::Corruption("very small log record"));
        continue;
      }
      UpdateCurrentWriteBatch(record);
      if (!current_status_.ok()) {
        return;
      }
      if (current_last_seq_ >= starting_sequence_number_) {
        if (strict && current_batch_seq_ != starting_sequence_number_) {
          current_status_ = Status::Corruption(
              "Gap in sequence number. Could not "
              "seek to required sequence number");
          reporter_.Info(current_status_.ToString().c_str());
          return;
        } else if (strict) {
          reporter_.Info(
              "Could seek required sequence number. Iterator will "
              "continue.");
        }
        is_valid_ = true;
        started_ =
            true;  // set started_ as we could seek till starting sequence
        return;
      } else {
        is_valid_ = false;
      }
    }
  }

  // Could not find start sequence in first file. If strict is set, we want to
  // seek exactly till the start sequence and it should have been present in
  // the file we scanned above. Otherwise, if there are more files, let
  // NextImpl() return the first batch from the next files that ends at or
  // above the start sequence. This is expected: the start sequence can be
  // missing from every WAL, for example when it was written without the WAL,
  // and the next files can be WALs with no writes.
  if (strict) {
    current_status_ = Status::Corruption(
        "Gap in sequence number. Could not "
        "seek to required sequence number");
    reporter_.Info(current_status_.ToString().c_str());
  } else if (files_->size() != 1) {
    reporter_.Info(
        "Start sequence was not found in the first WAL file, reading the next "
        "files");
    // Let NextImpl find the next available entry. started_ remains false
    // because we don't want to check for gaps while moving to start sequence
    NextImpl(/*internal=*/true, reseek_in_next);
  } else {
    StopBeforeRecoveryGap(files_->back()->LogNumber(), kMaxSequenceNumber);
  }
}

void WalIteratorImpl::Next() {
  if (!current_status_.ok()) {
    // Spent; the run ended and cannot be resumed. See WalIterator docs.
    return;
  }
  return NextImpl(/*internal=*/false, /*reseek_in_next=*/false);
}

void WalIteratorImpl::NextImpl(bool internal, bool reseek_in_next) {
  Slice record;
  is_valid_ = false;
  if (!internal && !started_) {
    // Runs every time until we can seek to the start sequence
    SeekToStartSequence(/*start_file_index=*/0, /*strict=*/false,
                        /*reseek_in_next=*/true);
    if (started_ || !current_status_.ok()) {
      // The seek stopped at the first batch at or after the start sequence,
      // so return that batch and do not read past it. Or the seek failed, so
      // keep its status.
      return;
    }
    // The seek read all listed files and found no batch at or after the start
    // sequence. It may also have opened no file, for example when no WAL is
    // listed, or when it read every listed file as a missing archived WAL. So
    // do not read on here. GetUpdatesSince() accepts only a start sequence at
    // or below the DB's last sequence, so the DB has written past the
    // iterator's files. End the run with TryAgain, so that the caller builds a
    // new iterator. The only exception is start sequence 0 in a DB whose last
    // sequence is 0: the iterator then stays OK.
    is_valid_ = false;
    if (current_last_seq_ != versions_->LastSequence()) {
      current_status_ =
          Status::TryAgain("Create a new iterator to fetch the new tail.");
    }
    return;
  }
  while (true) {
    // The reader is null only while a blog-format WAL waits for its header
    // (pending_log_reader_), or after a re-seek read a missing archived WAL as
    // empty (see SkipMissingArchivedWal()).
    assert(current_log_reader_ || pending_log_reader_ ||
           (internal && reseek_in_next));
    if (current_log_reader_ && current_log_reader_->IsEOF()) {
      current_log_reader_->UnmarkEOF();
    }
    if (current_log_reader_ || TryOpenLogReader()) {
      while (RestrictedRead(&record)) {
        if (record.size() < WriteBatchInternal::kHeader) {
          reporter_.Corruption(record.size(),
                               Status::Corruption("very small log record"));
          continue;
        } else {
          // started_ should be true if called by application
          assert(internal || started_);
          // started_ should be false if called internally
          assert(!internal || !started_);
          UpdateCurrentWriteBatch(record);
          if (internal && !started_) {
            // The iterator is still looking for the target sequence. Drop the
            // batches that end below the target here too, as
            // SeekToStartSequence() does in the first file. A file after the
            // first can hold such batches: with manual_wal_flush, a WAL that
            // the listing gave as having no writes can get buffered writes
            // after GetUpdatesSince(), also writes below the target (see
            // WalManager::RetainProbableWalFiles()).
            if (is_valid_ && current_last_seq_ < starting_sequence_number_) {
              is_valid_ = false;
              current_batch_.reset();
              continue;
            }
            started_ = true;
          }
          return;
        }
      }
    }

    // Open the next file
    if (current_file_index_ < files_->size() - 1) {
      ++current_file_index_;
      Status s = OpenLogReader(files_->at(current_file_index_).get());
      if (!s.ok() &&
          !SkipMissingArchivedWal(files_->at(current_file_index_).get(), s,
                                  reseek_in_next)) {
        is_valid_ = false;
        current_status_ = s;
        return;
      }
    } else {
      is_valid_ = false;
      if (StopBeforeRecoveryGap(files_->back()->LogNumber(),
                                kMaxSequenceNumber)) {
        return;
      } else if (internal && !started_) {
        // SeekToStartSequence() read all listed files and none holds a batch
        // at or after the start sequence, for example because it was written
        // without the WAL. As when the list has one file, this is not an
        // error. When the seek runs inside Next(), the outer NextImpl() call
        // returns right after the seek, and ends the run with TryAgain if the
        // DB has written past the iterator's files.
        current_status_ = Status::OK();
      } else if (current_last_seq_ == versions_->LastSequence()) {
        // Caught up. Not an error: the caller may call Next() again later to
        // pick up writes that have not happened yet.
        current_status_ = Status::OK();
      } else {
        // The DB has moved on but this iterator's set of WAL files is
        // exhausted, typically because the WAL was rotated after the file
        // list was collected. The caller must build a new iterator.
        const char* msg = "Create a new iterator to fetch the new tail.";
        current_status_ = Status::TryAgain(msg);
      }
      return;
    }
  }
}

bool WalIteratorImpl::IsBatchExpected(const WriteBatch* batch,
                                      const SequenceNumber expected_seq) {
  assert(batch);
  SequenceNumber batchSeq = WriteBatchInternal::Sequence(batch);
  if (batchSeq != expected_seq) {
    std::ostringstream oss;
    oss << "Discontinuity in log records. " << "Got seq=" << batchSeq << ", "
        << "Expected seq=" << expected_seq << ", "
        << "Last flushed seq=" << versions_->LastSequence() << ".";

    reporter_.Info(oss.str().c_str());
    return false;
  }
  return true;
}

void WalIteratorImpl::UpdateCurrentWriteBatch(const Slice& record) {
  std::unique_ptr<WriteBatch> batch(new WriteBatch());
  Status s = WriteBatchInternal::SetContents(batch.get(), record);
  s.PermitUncheckedError();  // TODO: What should we do with this error?

  const SequenceNumber batch_sequence =
      WriteBatchInternal::Sequence(batch.get());
  const SequenceNumber batch_last_sequence =
      batch_sequence + WriteBatchInternal::Count(batch.get()) - 1;
  SequenceNumber expected_seq = current_last_seq_ + 1;
  // If the iterator has started, then confirm that we get continuous batches
  if (started_ && !IsBatchExpected(batch.get(), expected_seq)) {
    // A run is contiguous, so a discontinuity ends it. Note that this is a
    // normal consequence of writes that bypass the WAL (WriteOptions::
    // disableWAL, IngestExternalFile()), not necessarily of data loss.
    is_valid_ = false;
    current_status_ = Status::NotFound("Gap in sequence numbers");
    return;
  }
  if (StopBeforeRecoveryGap(files_->at(current_file_index_)->LogNumber(),
                            batch_last_sequence)) {
    return;
  }

  // Batches before the starting sequence are only skipped.
  if (batch_last_sequence >= starting_sequence_number_) {
    s = MaybeExpandBlobIndexes(&batch);
    if (!s.ok()) {
      is_valid_ = false;
      current_status_ = s;
      reporter_.Info(current_status_.ToString().c_str());
      return;
    }
  }

  current_batch_seq_ = batch_sequence;
  current_last_seq_ = batch_last_sequence;
  // currentBatchSeq_ can only change here
  assert(current_last_seq_ <= versions_->LastSequence());

  current_batch_ = std::move(batch);
  is_valid_ = true;
  current_status_ = Status::OK();
}

bool WalIteratorImpl::StopBeforeRecoveryGap(
    uint64_t wal_number, SequenceNumber batch_last_sequence) {
  WalRecoverySequenceGap recovery_gap{};
  if (!recovery_sequence_tracker_->FirstAtOrAfter(starting_sequence_number_,
                                                  &recovery_gap)) {
    return false;
  }

  const bool gap_known_when_iterator_created =
      recovery_gap.generation <= recovery_sequence_generation_;
  const bool reached_gap = batch_last_sequence >= recovery_gap.start_sequence &&
                           (gap_known_when_iterator_created ||
                            wal_number >= recovery_gap.wal_number);
  if (!reached_gap) {
    return false;
  }

  is_valid_ = false;
  current_status_ = Status::NotFound(
      "Gap in sequence numbers after indeterminate WAL write through "
      "sequence " +
      std::to_string(recovery_gap.end_sequence));
  reporter_.Info(current_status_.ToString().c_str());
  return true;
}

bool WalIteratorImpl::SkipMissingArchivedWal(const WalFile* log_file,
                                             const Status& s,
                                             bool reseek_in_next) {
  // Background: an iterator that has not found its start sequence seeks to it
  // again on every Next(), and reopens the listed WAL files. Between two
  // calls, the archive purge can delete a listed archived WAL.
  //
  // In that re-seek only, a WAL file that the listing gave as archived and that
  // does not exist anymore is read as empty, and the walk goes on to the next
  // listed file. This cannot skip a file that holds the target, unless the
  // first seek hit a read error. The first seek (in GetUpdatesSince()) read
  // every listed file to its end and found no batch at or after the start
  // sequence, and an archived WAL never changes. So the missing file held no
  // batch that the iterator still needs.
  //
  // The read error exception: log::Reader treats a read error as the end of
  // the file, and this iterator does not check for read errors. So if the
  // first seek hit a read error in a file, that file may still hold the
  // target. If the purge then deletes the file, the re-seek reads it as empty,
  // and the run ends as if no file held the target (TryAgain), not with an
  // error.
  //
  // Every other failure keeps its error: a real I/O error, a missing file in
  // the first seek, and a missing file that the listing gave as live. A live
  // WAL may have received the target batch after the first seek, for example
  // with manual_wal_flush, where the target is still in the WAL buffer at the
  // first seek. If that WAL is later archived and purged, the error stays,
  // because the file was listed as live. A live WAL that was only moved to the
  // archive is still found there (see OpenLogFile()).
  if (!reseek_in_next || log_file->Type() != kArchivedLogFile ||
      !(s.IsNotFound() || s.IsPathNotFound())) {
    return false;
  }
  reporter_.Info(
      "An archived WAL file was deleted, reading it as empty while seeking to "
      "the start sequence again");
  current_log_reader_.reset();
  pending_log_reader_.reset();
  pending_log_reader_read_error_ = false;
  return true;
}

Status WalIteratorImpl::OpenLogReader(const WalFile* log_file) {
  std::unique_ptr<SequentialFileReader> file;
  Status s = OpenLogFile(log_file, &file);
  if (!s.ok()) {
    return s;
  }
  assert(file);
  pending_log_reader_read_error_ = false;
  current_log_reader_ = NewWalReader(
      options_->info_log, std::move(file), &reporter_,
      read_options_.verify_checksums_, log_file->LogNumber(),
      /*track_and_verify_wals=*/false, /*stop_replay_for_corruption=*/false,
      std::numeric_limits<uint64_t>::max(), PredecessorWALInfo(),
      /*buffered=*/false, &pending_log_reader_);
  if (current_log_reader_ != nullptr) {
    InitLogReader();
  }
  return Status::OK();
}
}  // namespace ROCKSDB_NAMESPACE
