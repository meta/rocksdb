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
// some tokens are never written. A fence-step ingestion
// (IngestExternalFileOptions::fence_token) also writes a token, together with
// its ingested files. Flushes of the records after the newest fence write no
// token. After a restart, the DB holds the records before the fence of the
// newest token, plus possibly some records after it. The application resumes
// the stream at that fence and must not apply those later records twice (see
// DBOptions::fence_mode and DB::GetLatestFence()).
//
// Full state: each new MANIFEST file starts with records that restate the
// whole DB state, including the newest token. A token that the MANIFEST holds
// only in this full state does not show where the records of that fence end.
//
// Fence step: a point where the DB holds exactly the records before one fence,
// and nothing after it. Three events create a fence step:
// 1. A seal (DB::SealAtFence()).
// 2. A fence-step ingestion (IngestExternalFileOptions::fence_token).
// 3. A DB open, but only when both of these hold for its newest token, for
//    example token 10: no SST file holds data after token 10, and the MANIFEST
//    shows where token 10 ends (token 10 is not only in the full state).
// A fence-step ingestion must start at a fence step: nothing may be written
// between the newest fence step and the ingestion.
//
// A fence token identifies one fence. RocksDB orders tokens by `ordinal`, which
// must strictly grow from one fence to the next. `payload` is opaque resume
// data for the application, for example its position in the stream. RocksDB
// stores it with the token and returns it unchanged. Keep it small, like a
// stream offset, because every column family record of every fence flush, of
// every fence-step ingestion, and of every new MANIFEST stores a copy. It must
// be smaller than 4 GiB, because the MANIFEST record stores its size in 32
// bits.
struct FenceToken {
  uint64_t ordinal = 0;
  std::string payload;

  bool operator==(const FenceToken& other) const = default;
};

// Options for DB::SealAtFence().
struct SealAtFenceOptions {
  // On a tail reader (DB::OpenAsTailReader()), true marks a bulk seal: the
  // seal of fence F_b right after a writer bulk load. The name means that the
  // reader's later writes wait for the install of F_b. The call does not wait
  // for the install, but the seal itself can still wait, for example behind a
  // write stop. Reads show the state before the bulk load until the catch-up
  // installs F_b.
  //
  // The writer ingests the bulk files with the fence token F_b
  // (IngestExternalFileOptions::fence_token), right after its seal at F_a, or
  // right after another bulk load (see "Bulk load" at DB::OpenAsTailReader()).
  // The reader seals F_a, then F_b with wait_for_install = true, with no write
  // in between. A reader that opened at F_a seals only F_b. The call returns
  // InvalidArgument when the reader wrote a record after its newest fence step
  // (its last seal that returned OK, or the end of its open). It does not
  // detect a write that runs at the same time as the call.
  //
  // A fence-mode writer returns InvalidArgument when it is true.
  bool wait_for_install = false;
};

}  // namespace ROCKSDB_NAMESPACE
