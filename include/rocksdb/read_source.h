//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

// ReadSource reports attempted FileSystem read paths for an application read.
// The values are bits: kMixed = kCache | kRemoteStorage.
//
// To enable it, initialize IODebugContext::read_source_state with a shared
// atomic byte set to kUnknown, and point ReadOptions::io_debug_context at that
// context. RocksDB shares only that byte with per-IO debug contexts; it does
// not use or fill the application context's other fields. The FileSystem ORs
// kCache or kRemoteStorage into the byte using fetch_or; RocksDB never sets a
// bit. The application loads the byte to observe the sources recorded so far.
//
// Block-based Get, MultiGet and iterator paths, and blob-value reads, report
// demand IO and user-read prefetch through the FileSystem. SST and blob-file
// initialization reads (including header/footer and open-time preload) are
// deliberately excluded. A cold read can therefore perform unreported remote
// I/O and still report kUnknown or kCache. This mask is not an exhaustive
// explanation of request latency.
//
// kCache means a cache inside the FileSystem, not RocksDB's block cache. Reads
// with no reported FileSystem IO leave the byte at kUnknown. A bit means the
// source was attempted, not that the read succeeded; a FileSystem that does
// not implement this protocol leaves the byte unchanged. Use a fresh byte for
// each read. Deferred prefetch can update a retained byte after an iterator is
// destroyed or a FileSystem Prefetch call returns; a load is an observation at
// that instant, not a guarantee that no further bits will be recorded.
enum class ReadSource : uint8_t {
  // No FileSystem source has been observed.
  kUnknown = 0,
  // The FileSystem attempted to read from its own cache.
  kCache = 1,
  // The FileSystem attempted to read from remote storage.
  kRemoteStorage = 2,
  // Both FileSystem cache and remote storage were attempted.
  kMixed = 3,
};

}  // namespace ROCKSDB_NAMESPACE
