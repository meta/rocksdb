//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <cinttypes>
#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>

#include "cache/cache_helpers.h"
#include "cache/typed_cache.h"
#include "db/blob/blob_file_reader.h"
#include "db/blob/blob_read_request.h"
#include "port/port.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/cache.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

struct ImmutableOptions;
struct FileOptions;
class HistogramImpl;
class Status;
class Slice;
class IOTracer;
class SharedBlobFileMetaData;
class BlogFileRegistry;

class BlobFileCache {
 public:
  BlobFileCache(Cache* cache, const ImmutableOptions* immutable_options,
                const FileOptions* file_options, uint32_t column_family_id,
                HistogramImpl* blob_file_read_hist,
                const std::shared_ptr<IOTracer>& io_tracer);

  BlobFileCache(const BlobFileCache&) = delete;
  BlobFileCache& operator=(const BlobFileCache&) = delete;
  BlobFileCache(BlobFileCache&&) = delete;
  BlobFileCache& operator=(BlobFileCache&&) = delete;

  ~BlobFileCache() = default;

  // Returns a cached reader for `blob_file`, opening and caching it on miss.
  // Checksum metadata is forwarded to the FileSystem through FileOptions when
  // the file is opened. A blob file's reader decodes compressed blobs with
  // the manager that ResolveDeclaredCompressionManager() finds for the name
  // the file declares through `configured_compression_manager` (the column
  // family's configured manager, null for the built-in one); a blog WAL
  // file's reader with the built-in manager (GetWalBlobCompressionManager()).
  // If `allow_footer_skip_retry` is true, a
  // footer-validation corruption retries once without requiring a footer; the
  // retry only applies when `expected_meta` is null, since a file with MANIFEST
  // metadata is expected to be sealed.
  //
  // When `expected_meta` is non-null, a freshly opened reader is verified
  // against it (physical size, format, schema version, file identity; for a
  // promoted blog WAL file, that the file covers its logical body size) before
  // caching; a mismatch returns Corruption and the reader is not cached. A
  // promoted blog WAL file is opened in wal_dir (see SetBlogFileRegistry()).
  // Readers served from the cache were verified when opened and are not
  // re-verified, except that a promoted blog WAL file's cached reader, possibly
  // opened while the file was still growing, refreshes its size in place to
  // cover the logical body size. Pass null for files without MANIFEST metadata
  // (e.g. in-flight direct-write files) to skip verification.
  Status GetBlobFileReader(const ReadOptions& read_options,
                           const BlobFileOpenInfo& blob_file,
                           CompressionManager* configured_compression_manager,
                           CacheHandleGuard<BlobFileReader>* blob_file_reader,
                           const SharedBlobFileMetaData* expected_meta,
                           bool allow_footer_skip_retry = false);

  // Opens a blob file reader without inserting it into the cache. When
  // `expected_meta` is non-null, the reader is verified against it the same
  // way as in GetBlobFileReader.
  Status OpenBlobFileReaderUncached(
      const ReadOptions& read_options, const BlobFileOpenInfo& blob_file,
      CompressionManager* configured_compression_manager,
      std::unique_ptr<BlobFileReader>* blob_file_reader,
      const SharedBlobFileMetaData* expected_meta,
      bool allow_footer_skip_retry = false);

  // Makes finalized checksum metadata available to direct-write fallback reads
  // whose pinned Version predates the blob-file addition. Any cached
  // footer-less reader is evicted as part of the same per-file transition.
  void RegisterBlobFileChecksum(const BlobFileOpenInfo& blob_file);

  // Stops retaining checksum metadata once no direct-write fallback can refer
  // to the file. Manifest-backed callers continue to provide it directly.
  void UnregisterBlobFileChecksum(uint64_t blob_file_number);

  // Inserts a freshly opened uncached reader unless another thread already
  // cached the same blob file.
  Status InsertBlobFileReader(
      uint64_t blob_file_number,
      std::unique_ptr<BlobFileReader>* blob_file_reader,
      CacheHandleGuard<BlobFileReader>* cached_blob_file_reader);

  // Installs a refresh-opened reader into the cache. If another thread has
  // already cached a reader opened on at least as large a file size, keep that
  // reader instead so a racing refresh cannot reintroduce an older active-file
  // view after the blob file grows.
  Status RefreshBlobFileReader(
      const BlobFileOpenInfo& blob_file,
      std::unique_ptr<BlobFileReader>* blob_file_reader,
      CacheHandleGuard<BlobFileReader>* cached_blob_file_reader);

  // Makes numbers registered in `registry` open as files in wal_dir
  // (BlogFileRegistry::GetPath()) instead of blob files of this column family.
  // Set once, before readers may need it; `registry` must outlive this cache.
  void SetBlogFileRegistry(const BlogFileRegistry* registry) {
    blog_file_registry_.store(registry, std::memory_order_release);
  }

  // Updates a reader of `blob_file_number` whose file may still grow
  // (BlobFileReader::MayGrow()) to the file's current size, or to its
  // registered logical body size once it no longer grows.
  Status RefreshFileSize(uint64_t blob_file_number,
                         BlobFileReader* blob_file_reader) const;

  // Called when a blob file is obsolete to ensure it is removed from the cache
  // to avoid effectively leaking the open file and assicated memory
  void Evict(uint64_t blob_file_number);

  // Used to identify cache entries for blob files (not normally useful)
  static const Cache::CacheItemHelper* GetHelper() {
    return CacheInterface::GetBasicHelper();
  }

 private:
  // For a promoted blog WAL file (`expected_meta` of one), refreshes the size
  // of the cached `*blob_file_reader` in place if it does not cover the logical
  // body size yet; Corruption, with the guard reset, if the file does not.
  Status CheckCachedReaderCoversMetadata(
      const SharedBlobFileMetaData* expected_meta,
      CacheHandleGuard<BlobFileReader>* blob_file_reader) const;

  Status OpenBlobFileReader(const ReadOptions& read_options,
                            const BlobFileOpenInfo& blob_file,
                            CompressionManager* configured_compression_manager,
                            const SharedBlobFileMetaData* expected_meta,
                            bool allow_footer_skip_retry,
                            std::unique_ptr<BlobFileReader>* blob_file_reader);

  // One attempt at opening a reader of `file_path`, which holds blob file
  // `blob_file_number` (a blog WAL file if `blog_wal_file`):
  // BlobFileReader::Open(), then FinishOpen() with the decoding compression
  // manager (see GetBlobFileReader()). On failure `*blob_file_reader` is left
  // empty.
  Status OpenAndFinishBlobFileReader(
      const ReadOptions& read_options, const FileOptions& file_options,
      uint64_t blob_file_number, const std::string& file_path,
      bool blog_wal_file, CompressionManager* configured_compression_manager,
      bool skip_footer_validation,
      std::unique_ptr<BlobFileReader>* blob_file_reader) const;

  using CacheInterface =
      BasicTypedCacheInterface<BlobFileReader, CacheEntryRole::kMisc>;
  using TypedHandle = CacheInterface::TypedHandle;
  CacheInterface cache_;
  // Note: mutex_ below is used to guard against multiple threads racing to open
  // the same file.
  Striped<CacheAlignedWrapper<port::Mutex>> mutex_;
  const ImmutableOptions* immutable_options_;
  const FileOptions* file_options_;
  uint32_t column_family_id_;
  HistogramImpl* blob_file_read_hist_;
  std::shared_ptr<IOTracer> io_tracer_;
  std::atomic<const BlogFileRegistry*> blog_file_registry_{nullptr};

  struct BlobFileChecksum {
    std::string value;
    std::string function_name;
  };
  std::unordered_map<uint64_t, BlobFileChecksum> blob_file_checksums_;
  mutable port::Mutex blob_file_checksums_mutex_;

  static constexpr size_t kNumberOfMutexStripes = 1 << 7;
};

}  // namespace ROCKSDB_NAMESPACE
