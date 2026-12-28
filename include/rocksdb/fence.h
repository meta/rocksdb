//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <string>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

// Fence mode (EXPERIMENTAL; see DBOptions::fence_mode).
//
// Background: some applications feed a DB from a durable, ordered input stream,
// and can replay the stream from any point. In fence mode the application marks
// points in that stream, called fences, and a flush job that writes the token
// of a fence holds no data written after that fence. The records after one
// fence, up to the next fence, form the interval of that next fence. A flush
// that persists the memtables through a fence writes the token of that fence,
// or of a newer fence, to the MANIFEST together with the new SST files. When
// seals come faster than flush jobs, a job writes only the newest token, so
// some tokens are never written. Flushes of the records after the newest fence
// write no token. After a restart, the DB holds the records before the fence of
// the newest token, plus possibly some records after it. The application
// resumes the stream at that fence and must not apply those later records twice
// (see DBOptions::fence_mode and DB::GetLatestFence()).
//
// A fence token identifies one fence. RocksDB orders tokens by `ordinal`, which
// must strictly grow from one fence to the next. `payload` is opaque resume
// data for the application, for example its position in the stream. RocksDB
// stores it with the token and returns it unchanged. Keep it small, like a
// stream offset: every column family record of every fence flush, and of every
// new MANIFEST, stores a copy.
struct FenceToken {
  uint64_t ordinal = 0;
  std::string payload;
};

// Options for DB::SealAtFence().
struct SealAtFenceOptions {
  // Reserved. Must be false: a DB in fence mode returns InvalidArgument when
  // it is true.
  bool wait_for_install = false;
};

}  // namespace ROCKSDB_NAMESPACE
