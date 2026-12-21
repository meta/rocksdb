//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blog_file_registry.h"

#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

void BlogFileRegistry::AddBlogFile(uint64_t file_number) {
  {
    MutexLock lock(&mutex_);
    files_.insert(file_number);
  }
  has_ever_registered_blog_file_.store(true, std::memory_order_release);
}

void BlogFileRegistry::RemoveBlogFile(uint64_t file_number) {
  MutexLock lock(&mutex_);
  files_.erase(file_number);
}

bool BlogFileRegistry::IsBlogFile(uint64_t file_number) const {
  MutexLock lock(&mutex_);
  return files_.find(file_number) != files_.end();
}

void BlogFileRegistry::GetBlogFileNumbers(
    std::vector<uint64_t>* file_numbers) const {
  assert(file_numbers != nullptr);
  MutexLock lock(&mutex_);
  for (uint64_t file_number : files_) {
    file_numbers->push_back(file_number);
  }
}

}  // namespace ROCKSDB_NAMESPACE
