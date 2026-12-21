//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blog_file_registry.h"

#include <utility>

#include "db/blob/blob_file_addition.h"
#include "db/blog_wal_reader.h"
#include "file/filename.h"
#include "rocksdb/slice.h"
#include "test_util/sync_point.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

Status BlogFileRegistry::CheckSameFile(
    uint64_t file_number, const FileInfo& registered,
    uint8_t other_schema_version, const std::string& other_file_identity,
    const std::string& other_compatibility_name,
    uint64_t other_logical_body_size) {
  if (registered.schema_version != other_schema_version ||
      registered.file_identity != other_file_identity ||
      registered.blob_compression_compatibility_name !=
          other_compatibility_name) {
    return Status::Corruption(
        "Blog file #" + std::to_string(file_number) +
        " does not match the file registered under its number (schema "
        "version, file identity or declared blob compression manager)");
  }
  if (registered.logical_body_size != 0 && other_logical_body_size != 0 &&
      registered.logical_body_size != other_logical_body_size) {
    return Status::Corruption("Blog file #" + std::to_string(file_number) +
                              " logical body size " +
                              std::to_string(other_logical_body_size) +
                              " does not match the registered " +
                              std::to_string(registered.logical_body_size));
  }
  return Status::OK();
}

void BlogFileRegistry::AddCreatedBlogFile(uint64_t file_number, FileInfo info) {
  {
    MutexLock lock(&mutex_);
    const std::pair<FileMap::iterator, bool> emplaced =
        files_.try_emplace(file_number);
    // File numbers are never reused.
    assert(emplaced.second);
    Entry& entry = emplaced.first->second;
    entry.info = std::move(info);
    entry.references = 1;
    entry.writer_closed = false;
  }
  has_ever_registered_blog_file_.store(true, std::memory_order_release);
}

Status BlogFileRegistry::AddReplayedBlogFile(uint64_t file_number,
                                             FileInfo info) {
  {
    MutexLock lock(&mutex_);
    const std::pair<FileMap::iterator, bool> emplaced =
        files_.try_emplace(file_number);
    Entry& entry = emplaced.first->second;
    if (emplaced.second) {
      entry.info = std::move(info);
    } else if (!info.file_identity.empty()) {
      // Promoted before the reopen, so registered from the MANIFEST. A file
      // that no memtable entry came from carries no header to compare.
      Status s = CheckSameFile(
          file_number, entry.info, info.schema_version, info.file_identity,
          info.blob_compression_compatibility_name, info.logical_body_size);
      if (!s.ok()) {
        return s;
      }
    }
    entry.writer_closed = true;
    ++entry.references;
  }
  has_ever_registered_blog_file_.store(true, std::memory_order_release);
  return Status::OK();
}

void BlogFileRegistry::SetLogicalBodySize(uint64_t file_number,
                                          uint64_t logical_body_size) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  assert(it != files_.end());
  if (it != files_.end() && it->second.info.logical_body_size == 0) {
    it->second.info.logical_body_size = logical_body_size;
  }
}

Status BlogFileRegistry::RefPromotedBlogFile(
    const BlobFileAddition& blob_file_addition) {
  assert(blob_file_addition.IsBlogWalFile());
  const uint64_t file_number = blob_file_addition.GetBlobFileNumber();
  TEST_SYNC_POINT("BlogFileRegistry::RefPromotedBlogFile");
  {
    MutexLock lock(&mutex_);
    const std::pair<FileMap::iterator, bool> emplaced =
        files_.try_emplace(file_number);
    Entry& entry = emplaced.first->second;
    entry.recorded = true;
    if (emplaced.second) {
      entry.info.schema_version = blob_file_addition.GetSchemaVersion();
      entry.info.file_identity = blob_file_addition.GetFileIdentity();
      entry.info.blob_compression_compatibility_name =
          blob_file_addition.GetBlobCompressionCompatibilityName();
      // Registered from MANIFEST recovery: this file has no active writer.
      entry.writer_closed = true;
    } else {
      Status s = CheckSameFile(
          file_number, entry.info, blob_file_addition.GetSchemaVersion(),
          blob_file_addition.GetFileIdentity(),
          blob_file_addition.GetBlobCompressionCompatibilityName(),
          blob_file_addition.GetLogicalBodySize());
      if (!s.ok()) {
        return s;
      }
    }
    if (entry.info.logical_body_size == 0) {
      entry.info.logical_body_size = blob_file_addition.GetLogicalBodySize();
    }
    ++entry.references;
  }
  has_ever_registered_blog_file_.store(true, std::memory_order_release);
  return Status::OK();
}

Status BlogFileRegistry::FinishManifestRecovery(
    const UnorderedMap<uint64_t, uint32_t>& current_files) {
  MutexLock lock(&mutex_);
  retired_.clear();
  for (FileMap::iterator it = files_.begin(); it != files_.end();) {
    if (it->second.references == 0) {
      // A replay that still needs the file registers it anew.
      it = files_.erase(it);
      continue;
    }
    // Files only older Versions record are not read through this instance;
    // check the declaration only for files the current Versions record.
    if (current_files.count(it->first) > 0) {
      Status s = GetWalBlobCompressionManager(
          it->second.info.blob_compression_compatibility_name,
          "blog WAL file #" + std::to_string(it->first), /*manager=*/nullptr);
      if (!s.ok()) {
        return s;
      }
    }
    ++it;
  }
  return Status::OK();
}

void BlogFileRegistry::RefBlogFilesInRange(uint64_t min_file_number,
                                           uint64_t max_file_number,
                                           UnorderedSet<uint64_t>* referenced) {
  assert(referenced != nullptr);
  MutexLock lock(&mutex_);
  for (auto& [file_number, entry] : files_) {
    if (file_number >= min_file_number && file_number <= max_file_number &&
        referenced->insert(file_number).second) {
      ++entry.references;
    }
  }
}

void BlogFileRegistry::RefBlogFiles(const std::vector<uint64_t>& file_numbers,
                                    UnorderedSet<uint64_t>* referenced) {
  assert(referenced != nullptr);
  TEST_SYNC_POINT_CALLBACK("BlogFileRegistry::RefBlogFiles",
                           const_cast<std::vector<uint64_t>*>(&file_numbers));
  MutexLock lock(&mutex_);
  for (uint64_t file_number : file_numbers) {
    const FileMap::iterator it = files_.find(file_number);
    TEST_SYNC_POINT("BlogFileRegistry::RefBlogFiles:Lookup");
    if (it != files_.end() && referenced->insert(file_number).second) {
      ++it->second.references;
    }
  }
}

bool BlogFileRegistry::UnrefBlogFile(uint64_t file_number) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  assert(it != files_.end());
  if (it == files_.end()) {
    return false;
  }
  assert(it->second.references > 0);
  if (--it->second.references == 0) {
    retired_.push_back(file_number);
    return false;
  }
  return true;
}

bool BlogFileRegistry::EndWalRole(uint64_t file_number) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  assert(it != files_.end());
  if (it == files_.end()) {
    return false;
  }
  assert(it->second.references > 0);
  // Always transition to kPendingRename and record in pending_: during
  // DB::Open(), recovery flushes can re-reference a replayed WAL after
  // EndWalRole() drops its count to zero, and GetPendingRenames() drops any
  // file that is retired and erased before then.
  it->second.state = State::kPendingRename;
  pending_.push_back(file_number);
  if (--it->second.references == 0) {
    retired_.push_back(file_number);
    return false;
  }
  return true;
}

bool BlogFileRegistry::MarkWriterClosed(uint64_t file_number) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  if (it == files_.end() || it->second.writer_closed) {
    return false;
  }
  it->second.writer_closed = true;
  return it->second.state == State::kPendingRename && it->second.references > 0;
}

bool BlogFileRegistry::PinBlogFileForRename(uint64_t file_number,
                                            FileInfo* info) {
  assert(info != nullptr);
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  if (it == files_.end() || it->second.references == 0 ||
      it->second.state == State::kBlobOnly || !it->second.writer_closed ||
      it->second.rename_in_progress) {
    return false;
  }
  if (it->second.state == State::kWal) {
    it->second.state = State::kPendingRename;
    pending_.push_back(file_number);
  }
  ++it->second.references;
  it->second.rename_in_progress = true;
  *info = it->second.info;
  return true;
}

bool BlogFileRegistry::UnpinBlogFileAfterRename(uint64_t file_number) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  assert(it != files_.end());
  if (it == files_.end()) {
    return false;
  }
  assert(it->second.rename_in_progress);
  it->second.rename_in_progress = false;
  assert(it->second.references > 0);
  if (--it->second.references == 0) {
    retired_.push_back(file_number);
    return false;
  }
  return true;
}

void BlogFileRegistry::TakeRetiredBlogFiles(std::vector<RetiredFile>* retired) {
  assert(retired != nullptr);
  MutexLock lock(&mutex_);
  for (uint64_t file_number : retired_) {
    const FileMap::iterator it = files_.find(file_number);
    // A number can be queued twice if it was referenced again in between.
    if (it == files_.end() || it->second.references != 0) {
      continue;
    }
    retired->push_back({file_number, it->second.state == State::kBlobOnly,
                        it->second.recorded});
    files_.erase(it);
  }
  retired_.clear();
}

void BlogFileRegistry::GetPendingRenames(std::vector<uint64_t>* renames) {
  assert(renames != nullptr);
  MutexLock lock(&mutex_);
  size_t kept = 0;
  for (uint64_t file_number : pending_) {
    TEST_SYNC_POINT_CALLBACK("BlogFileRegistry::GetPendingRenames:File",
                             &file_number);
    const FileMap::const_iterator it = files_.find(file_number);
    if (it == files_.end() || it->second.state != State::kPendingRename) {
      continue;
    }
    renames->push_back(file_number);
    pending_[kept++] = file_number;
  }
  pending_.resize(kept);
}

bool BlogFileRegistry::IsBlogFile(uint64_t file_number) const {
  MutexLock lock(&mutex_);
  return files_.find(file_number) != files_.end();
}

bool BlogFileRegistry::HasReferencedBlogFile() const {
  MutexLock lock(&mutex_);
  for (const auto& [file_number, entry] : files_) {
    if (entry.references > 0) {
      return true;
    }
  }
  return false;
}

void BlogFileRegistry::MarkRenamed(uint64_t file_number) {
  MutexLock lock(&mutex_);
  const FileMap::iterator it = files_.find(file_number);
  assert(it != files_.end());
  if (it != files_.end()) {
    it->second.state = State::kBlobOnly;
  }
}

std::string BlogFileRegistry::GetPath(const std::string& wal_dir,
                                      uint64_t file_number) const {
  MutexLock lock(&mutex_);
  const FileMap::const_iterator it = files_.find(file_number);
  return it != files_.end() && it->second.state == State::kBlobOnly
             ? BlobFileName(wal_dir, file_number)
             : LogFileName(wal_dir, file_number);
}

bool BlogFileRegistry::GetLogicalBodySize(uint64_t file_number,
                                          uint64_t* size) const {
  assert(size != nullptr);
  MutexLock lock(&mutex_);
  const FileMap::const_iterator it = files_.find(file_number);
  if (it == files_.end() || it->second.info.logical_body_size == 0) {
    return false;
  }
  *size = it->second.info.logical_body_size;
  return true;
}

bool BlogFileRegistry::GetFileInfo(uint64_t file_number, FileInfo* info) const {
  assert(info != nullptr);
  MutexLock lock(&mutex_);
  const FileMap::const_iterator it = files_.find(file_number);
  if (it == files_.end()) {
    return false;
  }
  *info = it->second.info;
  return true;
}

void BlogFileRegistry::GetBlogFileNumbers(
    std::vector<uint64_t>* file_numbers) const {
  assert(file_numbers != nullptr);
  MutexLock lock(&mutex_);
  for (const auto& [file_number, entry] : files_) {
    file_numbers->push_back(file_number);
  }
}

std::vector<uint64_t> BlogFileRegistry::GetRenamedBlogFiles() const {
  std::vector<uint64_t> renamed;
  MutexLock lock(&mutex_);
  for (const auto& [file_number, entry] : files_) {
    if (entry.state == State::kBlobOnly) {
      renamed.push_back(file_number);
    }
  }
  return renamed;
}

bool BlogFileRegistry::GetSchemaVersion(uint64_t file_number,
                                        uint8_t* schema_version) const {
  assert(schema_version != nullptr);
  MutexLock lock(&mutex_);
  const FileMap::const_iterator it = files_.find(file_number);
  if (it == files_.end()) {
    return false;
  }
  *schema_version = it->second.info.schema_version;
  return true;
}

uint32_t BlogFileRegistry::TEST_GetReferences(uint64_t file_number) const {
  MutexLock lock(&mutex_);
  const FileMap::const_iterator it = files_.find(file_number);
  return it == files_.end() ? 0 : it->second.references;
}

}  // namespace ROCKSDB_NAMESPACE
