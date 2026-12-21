//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <cstdint>
#include <vector>

#include "port/port.h"
#include "rocksdb/rocksdb_namespace.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {

// DB-level registry of the live blog WAL files: blog-format WALs that may
// hold blob records (blob_direct_write_v2). A BlobIndex carries the number of
// the file holding its blob; for a number registered here that file is
// wal_dir/NNNNNN.log, not a blob file of any column family's Version.
//
// Readers of registered files are opened through BlobFileCache, which keys
// readers by file number in the DB's shared table cache, so every column
// family reads a given file through one cached reader. A shared blog WAL
// reader therefore must not hold column-family-owned state.
//
// A file is added when it becomes a live WAL of this DB instance (created,
// or replayed at open and kept alive) and removed when it stops being one
// (deleted or recycled). AddBlogFile() and RemoveBlogFile() are called with
// the DB mutex held; the other functions may be called from any thread.
//
// Size invariant: a registered file never shrinks below any byte that a
// published BlobIndex references, which is what lets a cached reader only
// ever raise the size it bounds reads by (BlobFileReader::RefreshFileSize()).
// The legitimate shrinks only trim bytes past the last record that a
// published BlobIndex may reference: the truncation after the footer in
// BlogWalWriter::Close(), direct-I/O tail truncation, recovery truncation
// (before the file is registered), and the truncation at DB close of a WAL
// whose last write group failed its memtable insert, so its sequence numbers
// were never published (DBImpl::LogWriterNumber::ClearWriter()). Retirement
// (deletion or recycling) removes the file and evicts its cached reader
// before the file is deleted or reused, so no reader of the old file reads a
// reused one.
class BlogFileRegistry {
 public:
  BlogFileRegistry() = default;
  ~BlogFileRegistry() = default;
  BlogFileRegistry(const BlogFileRegistry&) = delete;
  BlogFileRegistry& operator=(const BlogFileRegistry&) = delete;
  BlogFileRegistry(BlogFileRegistry&&) = delete;
  BlogFileRegistry& operator=(BlogFileRegistry&&) = delete;

  // Registers `file_number` as a live blog WAL. The only way to add a file.
  void AddBlogFile(uint64_t file_number);
  void RemoveBlogFile(uint64_t file_number);
  // Returns true if `file_number` is registered.
  bool IsBlogFile(uint64_t file_number) const;
  // Appends the numbers of all registered files.
  void GetBlogFileNumbers(std::vector<uint64_t>* file_numbers) const;

  // True once any file has been registered. Until then no memtable of this
  // DB instance can hold a BlobIndex into a blog WAL file, so read paths skip
  // resolving memtable blob indexes for it. Never reset.
  bool HasEverRegisteredBlogFile() const {
    return has_ever_registered_blog_file_.load(std::memory_order_acquire);
  }

 private:
  mutable port::Mutex mutex_;
  UnorderedSet<uint64_t> files_;
  std::atomic<bool> has_ever_registered_blog_file_{false};
};

}  // namespace ROCKSDB_NAMESPACE
