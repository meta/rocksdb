//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blob_file_cache.h"

#include <cassert>
#include <memory>
#include <utility>

#include "db/blob/blob_file_meta.h"
#include "db/blob/blob_file_reader.h"
#include "db/blob/blog_file_registry.h"
#include "db/blog_wal_reader.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "monitoring/statistics_impl.h"
#include "options/cf_options.h"
#include "rocksdb/cache.h"
#include "rocksdb/slice.h"
#include "rocksdb/statistics.h"
#include "test_util/sync_point.h"
#include "trace_replay/io_tracer.h"
#include "util/compression.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {

BlobFileCache::BlobFileCache(Cache* cache,
                             const ImmutableOptions* immutable_options,
                             const FileOptions* file_options,
                             uint32_t column_family_id,
                             HistogramImpl* blob_file_read_hist,
                             const std::shared_ptr<IOTracer>& io_tracer)
    : cache_(cache),
      mutex_(kNumberOfMutexStripes),
      immutable_options_(immutable_options),
      file_options_(file_options),
      column_family_id_(column_family_id),
      blob_file_read_hist_(blob_file_read_hist),
      io_tracer_(io_tracer) {
  assert(cache_);
  assert(immutable_options_);
  assert(file_options_);
}

Status BlobFileCache::GetBlobFileReader(
    const ReadOptions& read_options, const BlobFileOpenInfo& blob_file,
    CompressionManager* configured_compression_manager,
    CacheHandleGuard<BlobFileReader>* blob_file_reader,
    const SharedBlobFileMetaData* expected_meta, bool allow_footer_skip_retry) {
  assert(blob_file_reader);
  assert(blob_file_reader->IsEmpty());

  const uint64_t blob_file_number = blob_file.file_number;

  // NOTE: sharing same Cache with table_cache
  const Slice key = GetSliceForKey(&blob_file_number);

  assert(cache_);

  TypedHandle* handle = cache_.Lookup(key);
  if (handle) {
    *blob_file_reader = cache_.Guard(handle);
    return Status::OK();
  }

  TEST_SYNC_POINT("BlobFileCache::GetBlobFileReader:DoubleCheck");

  // Check again while holding mutex
  MutexLock lock(&mutex_.Get(key));

  handle = cache_.Lookup(key);
  if (handle) {
    *blob_file_reader = cache_.Guard(handle);
    return Status::OK();
  }

  assert(immutable_options_);
  Statistics* const statistics = immutable_options_->stats;

  RecordTick(statistics, NO_FILE_OPENS);

  std::unique_ptr<BlobFileReader> reader;

  {
    Status s = OpenBlobFileReader(read_options, blob_file,
                                  configured_compression_manager, expected_meta,
                                  allow_footer_skip_retry, &reader);
    if (!s.ok()) {
      ROCKS_LOG_WARN(immutable_options_->logger,
                     "BlobFileCache open failed for blob file %" PRIu64
                     " in CF %u: %s",
                     blob_file_number, column_family_id_, s.ToString().c_str());
      RecordTick(statistics, NO_FILE_ERRORS);
      return s;
    }
  }

  {
    constexpr size_t charge = 1;

    const Status s = cache_.Insert(key, reader.get(), charge, &handle);
    if (!s.ok()) {
      RecordTick(statistics, NO_FILE_ERRORS);
      return s;
    }
  }

  [[maybe_unused]] BlobFileReader* released_reader = reader.release();

  *blob_file_reader = cache_.Guard(handle);

  return Status::OK();
}

Status BlobFileCache::OpenBlobFileReaderUncached(
    const ReadOptions& read_options, const BlobFileOpenInfo& blob_file,
    CompressionManager* configured_compression_manager,
    std::unique_ptr<BlobFileReader>* blob_file_reader,
    const SharedBlobFileMetaData* expected_meta, bool allow_footer_skip_retry) {
  assert(blob_file_reader);
  assert(!*blob_file_reader);

  Statistics* const statistics = immutable_options_->stats;
  RecordTick(statistics, NO_FILE_OPENS);

  Status s = OpenBlobFileReader(read_options, blob_file,
                                configured_compression_manager, expected_meta,
                                allow_footer_skip_retry, blob_file_reader);
  if (!s.ok()) {
    RecordTick(statistics, NO_FILE_ERRORS);
  }
  return s;
}

void BlobFileCache::RegisterBlobFileChecksum(
    const BlobFileOpenInfo& blob_file) {
  assert(blob_file.file_checksum.empty() ==
         blob_file.file_checksum_func_name.empty());
  if (blob_file.file_checksum.empty()) {
    return;
  }

  const Slice key = GetSliceForKey(&blob_file.file_number);
  MutexLock cache_lock(&mutex_.Get(key));
  {
    MutexLock checksum_lock(&blob_file_checksums_mutex_);
    BlobFileChecksum& checksum = blob_file_checksums_[blob_file.file_number];
    checksum.value = blob_file.file_checksum.ToString();
    checksum.function_name = blob_file.file_checksum_func_name.ToString();
  }

  // Readers opened while the file was active did not carry finalized metadata
  // and may also have observed a footer-less file size.
  cache_.get()->Erase(key);
}

void BlobFileCache::UnregisterBlobFileChecksum(uint64_t blob_file_number) {
  MutexLock checksum_lock(&blob_file_checksums_mutex_);
  blob_file_checksums_.erase(blob_file_number);
}

Status BlobFileCache::OpenBlobFileReader(
    const ReadOptions& read_options, const BlobFileOpenInfo& blob_file,
    CompressionManager* configured_compression_manager,
    const SharedBlobFileMetaData* expected_meta, bool allow_footer_skip_retry,
    std::unique_ptr<BlobFileReader>* blob_file_reader) {
  assert(file_options_);
  assert(blob_file.file_checksum.empty() ==
         blob_file.file_checksum_func_name.empty());

  FileOptions file_options = *file_options_;
  if (!blob_file.file_checksum.empty()) {
    file_options.file_checksum = blob_file.file_checksum.ToString();
    file_options.file_checksum_func_name =
        blob_file.file_checksum_func_name.ToString();
  } else {
    MutexLock checksum_lock(&blob_file_checksums_mutex_);
    const auto it = blob_file_checksums_.find(blob_file.file_number);
    if (it != blob_file_checksums_.end()) {
      file_options.file_checksum = it->second.value;
      file_options.file_checksum_func_name = it->second.function_name;
    } else {
      file_options.file_checksum.clear();
      file_options.file_checksum_func_name.clear();
    }
  }

  // A number registered in the BlogFileRegistry names a live blog-format WAL
  // holding blob records: never sealed as a blob file, and possibly still
  // being appended to. It is wal_dir/NNNNNN.log, and the manager that decodes
  // its blob records is the one registered with it.
  const BlogFileRegistry* const blog_file_registry =
      blog_file_registry_.load(std::memory_order_acquire);
  const bool blog_wal_file =
      blog_file_registry != nullptr && expected_meta == nullptr &&
      blog_file_registry->IsBlogFile(blob_file.file_number);
  std::string file_path;
  if (blog_wal_file) {
    file_path =
        LogFileName(immutable_options_->GetWalDir(), blob_file.file_number);
  } else {
    const std::vector<DbPath>& cf_paths = immutable_options_->cf_paths;
    assert(!cf_paths.empty());
    file_path = BlobFileName(cf_paths.front().path, blob_file.file_number);
  }

  ReadOptions open_read_options = read_options;
  open_read_options.io_debug_context = nullptr;
  // A blog WAL file has no blob footer to validate.
  Status s = OpenAndFinishBlobFileReader(
      open_read_options, file_options, blob_file.file_number, file_path,
      blog_wal_file, configured_compression_manager,
      /*skip_footer_validation=*/blog_wal_file, blob_file_reader);
  // A file with MANIFEST metadata is expected to be sealed, so a footer
  // validation failure stands; the footer-skip retry is only for blob files
  // without metadata (e.g. in-flight direct-write files).
  if (!s.ok() && s.IsCorruption() && !blog_wal_file &&
      allow_footer_skip_retry && expected_meta == nullptr) {
    s = OpenAndFinishBlobFileReader(
        open_read_options, file_options, blob_file.file_number, file_path,
        blog_wal_file, configured_compression_manager,
        /*skip_footer_validation=*/true, blob_file_reader);
  }
  if (s.ok() && expected_meta != nullptr) {
    s = (*blob_file_reader)
            ->VerifyAgainstManifestMetadata(
                expected_meta->GetPhysicalBlobFileSize(),
                expected_meta->GetSchemaVersion(),
                expected_meta->GetFileIdentity());
  }
  if (!s.ok()) {
    // Leave the output empty on failure, matching BlobFileReader::Create.
    blob_file_reader->reset();
  }
  return s;
}

Status BlobFileCache::OpenAndFinishBlobFileReader(
    const ReadOptions& read_options, const FileOptions& file_options,
    uint64_t blob_file_number, const std::string& file_path, bool blog_wal_file,
    CompressionManager* configured_compression_manager,
    bool skip_footer_validation,
    std::unique_ptr<BlobFileReader>* blob_file_reader) const {
  Status s = BlobFileReader::Open(
      *immutable_options_, read_options, file_options, column_family_id_,
      blog_wal_file ? nullptr : blob_file_read_hist_, blob_file_number,
      file_path, blog_wal_file, io_tracer_, skip_footer_validation,
      blob_file_reader);
  if (!s.ok()) {
    return s;
  }
  std::shared_ptr<CompressionManager> decoding_compression_manager;
  const std::string& declared_name =
      (*blob_file_reader)->GetDeclaredBlobCompressionName();
  if (blog_wal_file) {
    // Not the reading column family's manager: one reader serves them all.
    s = GetWalBlobCompressionManager(declared_name, file_path,
                                     &decoding_compression_manager);
  } else if (!declared_name.empty()) {
    s = ResolveDeclaredCompressionManager(declared_name,
                                          configured_compression_manager,
                                          &decoding_compression_manager);
  }
  if (s.ok()) {
    s = (*blob_file_reader)
            ->FinishOpen(read_options, decoding_compression_manager.get());
  }
  if (!s.ok()) {
    blob_file_reader->reset();
  }
  return s;
}

Status BlobFileCache::InsertBlobFileReader(
    uint64_t blob_file_number,
    std::unique_ptr<BlobFileReader>* blob_file_reader,
    CacheHandleGuard<BlobFileReader>* cached_blob_file_reader) {
  assert(blob_file_reader);
  assert(*blob_file_reader);
  assert(cached_blob_file_reader);
  assert(cached_blob_file_reader->IsEmpty());

  const Slice key = GetSliceForKey(&blob_file_number);
  // Serialize refreshes for the same blob file. The cache API does not expose
  // a conditional replace, so refresh is intentionally modeled as
  // Lookup/optional Erase/Insert under this per-key mutex.
  MutexLock lock(&mutex_.Get(key));

  TypedHandle* handle = cache_.Lookup(key);
  if (handle) {
    *cached_blob_file_reader = cache_.Guard(handle);
    blob_file_reader->reset();
    return Status::OK();
  }

  constexpr size_t charge = 1;
  Status s = cache_.Insert(key, blob_file_reader->get(), charge, &handle);
  if (!s.ok()) {
    RecordTick(immutable_options_->stats, NO_FILE_ERRORS);
    return s;
  }

  // Ownership transferred to the cache.
  [[maybe_unused]] BlobFileReader* released_reader =
      blob_file_reader->release();
  *cached_blob_file_reader = cache_.Guard(handle);
  return Status::OK();
}

Status BlobFileCache::RefreshBlobFileReader(
    const BlobFileOpenInfo& blob_file,
    std::unique_ptr<BlobFileReader>* blob_file_reader,
    CacheHandleGuard<BlobFileReader>* cached_blob_file_reader) {
  assert(blob_file_reader);
  assert(*blob_file_reader);
  assert(cached_blob_file_reader);
  assert(cached_blob_file_reader->IsEmpty());

  const Slice key = GetSliceForKey(&blob_file.file_number);
  MutexLock lock(&mutex_.Get(key));

  TypedHandle* handle = cache_.Lookup(key);

  if (blob_file.file_checksum.empty()) {
    MutexLock checksum_lock(&blob_file_checksums_mutex_);
    if (blob_file_checksums_.find(blob_file.file_number) !=
        blob_file_checksums_.end()) {
      // This reader can have been opened just before finalization registered
      // checksum metadata. Never let such a racing refresh repopulate the
      // cache.
      if (handle) {
        *cached_blob_file_reader = cache_.Guard(handle);
      }
      blob_file_reader->reset();
      return Status::OK();
    }
  }

  if (handle) {
    BlobFileReader* const cached_reader = cache_.Value(handle);
    assert(cached_reader != nullptr);

    // Active direct-write blob files can grow between refresh attempts. Keep
    // whichever reader observed the larger on-disk size so an older refresh
    // cannot overwrite a newer one that another thread already installed.
    if (cached_reader->GetFileSize() >= (*blob_file_reader)->GetFileSize()) {
      *cached_blob_file_reader = cache_.Guard(handle);
      blob_file_reader->reset();
      return Status::OK();
    }

    cache_.Release(handle);
    cache_.get()->Erase(key);
  }

  constexpr size_t charge = 1;
  Status s = cache_.Insert(key, blob_file_reader->get(), charge, &handle);
  if (!s.ok()) {
    RecordTick(immutable_options_->stats, NO_FILE_ERRORS);
    return s;
  }

  // Ownership transferred to the cache.
  [[maybe_unused]] BlobFileReader* released_reader =
      blob_file_reader->release();
  *cached_blob_file_reader = cache_.Guard(handle);
  return Status::OK();
}

Status BlobFileCache::RefreshFileSize(BlobFileReader* blob_file_reader) const {
  assert(blob_file_reader != nullptr);
  assert(immutable_options_);
  return blob_file_reader->RefreshFileSize(immutable_options_->fs.get());
}

void BlobFileCache::Evict(uint64_t blob_file_number) {
  // NOTE: sharing same Cache with table_cache
  const Slice key = GetSliceForKey(&blob_file_number);

  assert(cache_);

  MutexLock lock(&mutex_.Get(key));
  cache_.get()->Erase(key);
}

}  // namespace ROCKSDB_NAMESPACE
