//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/options.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;

// An input SST and the exact level where it will be installed.
struct LsmEditFile {
  std::string path;
  int level = 0;
};

// Identifies a live SST by its level and file number at commit time.
struct LsmEditFileDeletion {
  int level = 0;
  uint64_t file_number = 0;
};

enum class LsmEditDeletionMode {
  // Replace the range by removing the SSTs identified during preparation at
  // every level. Commit returns TryAgain if the overlapping SSTs change.
  // A file straddles the range if its recorded key bounds overlap the range
  // but are not wholly inside it. A straddler at preparation causes
  // InvalidArgument, even if it has no actual key in range. RocksDB neither
  // probes nor splits the file and does not add a covering range tombstone.
  kFilesInRange,
  // Remove only the named files. This is not a logical key deletion: if L2
  // supplies k="new" and L5 still has k="old", removing only the L2 file
  // exposes "old". Removing a file with a deletion can likewise reveal a key.
  kExplicitFiles,
};

// EXPERIMENTAL. Controls input staging and snapshot consistency during an
// LSM edit. RocksDB never removes the caller's source pathname.
struct LsmEditOptions {
  // Request hard links instead of copying. The source bytes must not change
  // during preparation, or while RocksDB retains a link to them.
  bool link_files = false;

  // When false, existing read snapshots do not prevent commit. Reads using
  // one of those snapshots may see added records at or below its sequence
  // number or lose access to records in removed SSTs. Do not rely on repeatable
  // reads across such an edit. Set true to have the edit return TryAgain
  // instead if a read snapshot is held. Transaction write-conflict snapshots
  // prevent commit in either mode.
  bool snapshot_consistency = false;
};

// EXPERIMENTAL. Describes one atomic edit to a flushed LSM layout. Use it when
// the application already knows which files to install or remove, for example
// to replace a file-aligned range with SSTs built offline. RocksDB checks file
// placement and sequence order, not whether the result matches the caller's
// intended data. See DB::ApplyLsmEdit() for snapshot and retry rules.
struct LsmEdit {
  ColumnFamilyHandle* column_family = nullptr;
  // Half-open [start, limit) in the column family's comparator order. Set
  // both endpoints for kFilesInRange. In kExplicitFiles, an unset range puts
  // no key bounds on the adds or named removals. Endpoint bytes are borrowed
  // for the call; PrepareLsmEdit copies them.
  RangeOpt range;
  LsmEditDeletionMode deletion_mode = LsmEditDeletionMode::kExplicitFiles;
  // Used only with kExplicitFiles. File numbers must be distinct, and each
  // file must still be live at its named level when the edit commits.
  std::vector<LsmEditFileDeletion> delete_files;

  // Inputs must be self-contained SSTs with only point puts and deletes.
  // Do not edit keys written with SingleDelete: changing its paired records
  // can change its meaning. DB-generated files keep their own sequences.
  // For a V2 SST created with SstFileWriter whose records and file-wide
  // sequence metadata are still zero, RocksDB can assign one global sequence
  // number that applies to every record in that file.
  //
  // An added file's key bounds must not overlap another added or retained file
  // at the same level, including L0. Across levels the whole sequence range of
  // the added file must be newer than overlapping deeper files and older than
  // overlapping files nearer L0. For example, an L2 file between L1 @30 and
  // L5 @10 needs a sequence in [11, 29]. Equal sequences are not allowed for
  // these overlapping files. Checks use file-wide bounds, not matching keys;
  // a layout that passes a per-key check can still be rejected. RocksDB also
  // rejects overlapping shallower SSTs with range tombstones: tombstones
  // synthesized by a prior read could otherwise hide newly imported keys.
  std::vector<LsmEditFile> add_files;
};

}  // namespace ROCKSDB_NAMESPACE
