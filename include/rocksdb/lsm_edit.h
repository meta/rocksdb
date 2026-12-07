//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/advanced_options.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;

// Atomically install caller-declared SST layouts. A run is one L0 file or a
// nonzero level. A straddler's file boundaries overlap the edit range and
// extend beyond it. Source priority resolves supported point ties by
// preferring shallower levels and newer L0 files. Required MANIFEST metadata
// preserves that ordering on reopen and makes unsupported older readers fail.
//
// LSM edit rules:
// - kExplicitFiles deletes listed files; kFilesInRange replaces a range.
// - Half-open ranges bound caller additions/deletions; explicit level splits
//   and destination rewrites can preserve data outside those boundaries.
// - L1 and deeper levels stay disjoint by file boundaries. L0 permits runs in
//   input order, oldest first. Probing does not relax same-level boundaries.
// - Point ties are supported at sequence zero across levels and at any sequence
//   between L0 runs. Shallower levels and newer L0 runs win (source priority).
//   Ordering-dependent ties require a MANIFEST marker. Range tombstones delete
//   only strictly older points. Equal merge operands require consolidation.
//
// Sequence numbers:
// Entry sequences are preserved by default. Fresh global sequences are limited
// to eligible SstFileWriter V2 range replacements; sequence zero alone is
// insufficient. See LsmEdit::add_files for eligibility and placement rules, and
// LsmEditFile::zero_sequence_numbers
// for explicit input normalization during merging. The destination sequence
// watermark reaches the highest preserved or assigned sequence for future
// writes.

// EXPERIMENTAL
//
// One external SST file to install, together with the level it will occupy.
// See DB::ApplyLsmEdit().
struct LsmEditFile {
  // Path to the external SST file. The file is linked, moved or copied into
  // the DB directory according to LsmEditOptions.
  std::string path;

  // Exact target level unless allow_replacement_file_relocation moves eligible
  // sequence-zero range replacements upward. Same-level boundaries follow the
  // rules above; optional merging/splitting must leave disjoint outputs.
  // See LsmEdit::add_files for sequence assignment and validation.
  // The last level of a CF with cf_allow_ingest_behind remains reserved for
  // IngestExternalFile(ingest_behind=true).
  int level = 0;

  // Whole-file checksum of `path` and the name of the function that produced
  // it. Both must be non-empty or both empty, and an edit must supply them for
  // either every file or no files. See LsmEditOptions::verify_file_checksum
  // for how they are used.
  std::string checksum;
  std::string checksum_func_name;

  // Reset this input's entry sequence numbers to zero while merging. Useful
  // for an exported copy of another DB whose local sequences must not
  // outrank concurrent updates. Requires merge_incoming_files and point-only
  // exported inputs (no merge operands or range tombstones). Only the latest
  // point version in each reset input is retained; later inputs break ties.
  bool zero_sequence_numbers = false;
};

// One live SST file to remove, identified by its current level and file
// number. See LsmEdit::deletion_mode.
struct LsmEditFileDeletion {
  int level = 0;
  uint64_t file_number = 0;
};

// Split existing SSTs at one nonzero level using comparator-ordered user-key
// boundaries. Each cut belongs to the partition on its right. Files already
// aligned to the cuts remain untouched; N cuts produce at most N+1 nonempty
// pieces per file. Logical data and snapshot-visible history are retained.
// For cuts {"b", "d", "f"}, outputs cover keys before b, [b, d), [d, f),
// and keys from f onward. Empty partitions produce no SST.
struct LsmEditLevelSplit {
  int level = 0;
  std::vector<std::string> cut_points;
};

enum class LsmEditDeletionMode {
  // Delete every existing file wholly contained in LsmEdit::range. Retain and
  // optionally probe files that cross a range boundary.
  kFilesInRange,

  // Caller-requested deletions are exactly LsmEdit::delete_files; separate
  // merge/split requests may replace originals while retaining their data.
  // The range only bounds caller additions and deletions; unlisted contents
  // remain present.
  kExplicitFiles,
};

// EXPERIMENTAL
//
// Options for DB::ApplyLsmEdit(), applying to every LsmEdit in the call.
struct LsmEditOptions {
  // Hard-link the files into the DB instead of copying them, falling back to a
  // copy when the filesystem cannot link across the two locations. The source
  // paths are removed on success. Cannot be combined with `link_files`.
  bool move_files = false;

  // Hard-link the files into the DB instead of copying them, leaving the
  // source paths in place. Appropriate when the files belong to a live DB that
  // the caller will drop separately. Cannot be combined with `move_files`.
  bool link_files = false;

  // Recompute each file's whole-file checksum and compare it against the
  // LsmEditFile::checksum supplied by the caller. Only meaningful when the DB
  // has a file_checksum_gen_factory and the caller supplied checksums.
  bool verify_file_checksum = true;

  // Permit flushing memtable overlaps before installation. When false, an
  // overlap fails instead of waiting for a flush. Deletion-only edits leave
  // memtables intact. A preserved-sequence bounded range replacement also
  // requires the pending point/range-tombstone extents to fit in its range:
  // mixed extents may flush into a non-empty straddler and are rejected before
  // write-queue admission, then checked again for races. This union check is
  // conservative when immutable memtables are already flushing separately.
  bool allow_blocking_flush = true;

  // Populate the block cache with blocks read while installing the files.
  // Grafted data is usually cold at install time, so the default avoids
  // evicting live working-set blocks.
  bool fill_cache = false;

  // In kFilesInRange mode, how to treat an existing file whose key range
  // crosses an edit's range boundary while lying partly outside it
  // ("straddling"). Such a file cannot simply be dropped, because the part
  // outside the range must survive.
  //
  // When true, preparation probes every straddling file of a bounded range
  // replacement, including eligible sequence-zero replacements. Results are
  // used when sequences are preserved or a covering tombstone cannot be placed.
  // If the probe finds no point entries or covering range tombstones in the
  // edit range, the file can stay unchanged without aligning the range to file
  // boundaries. Probe work scales with straddler count, including L0. Races
  // that invalidate the checked destination state return TryAgain.
  //
  // When false, such a straddling file fails the edit. A replacement whose
  // files all support global sequence assignment instead uses a covering
  // tombstone when placement permits it. See LsmEdit::add_files.
  bool probe_straddling_files = true;

  // Temperature hint for reading the files being installed.
  Temperature file_temperature = Temperature::kUnknown;

  // Max threads used to open the installed files while committing.
  int file_opening_threads = 16;

  // Allow an eligible sequence-zero range replacement to move files toward
  // L0 when their declared levels leave no room for a covering tombstone.
  // Relative level order and L0 input order are preserved, with L0 serving as
  // overflow. Other edits always use their exact declared levels.
  bool allow_replacement_file_relocation = false;

  // Compact incoming files assigned to each level into one output SST using
  // that level's table/compression options. On its own this rewrites only
  // incoming files; destination merging/splitting is separately opt-in.
  // Higher sequences win; for equal sequences, later incoming files take
  // precedence. Deletes, merge operands and range tombstones retain their
  // normal RocksDB semantics. The output is
  // built during preparation and installed atomically with the rest of the
  // edit.
  // If equal-key/sequence merge operands cannot be consolidated with their
  // available base or by partial merging, the edit returns NotSupported.
  // Equal-key/sequence ties involving SingleDelete return NotSupported in
  // both merged and unmerged edits.
  // Merged outputs preserve entry sequences rather than using external SST
  // V2 global-sequence assignment. Range replacement therefore probes retained
  // straddlers instead of generating a covering replacement tombstone.
  bool merge_incoming_files = false;

  // Include live destination SSTs whose boundaries overlap the merged output
  // at its declared level. Replace those SSTs atomically with the merged file,
  // retaining their keys outside the incoming range and their entry sequences.
  // Effective live-file sequences include MANIFEST-assigned global overrides.
  // Requires merge_incoming_files and an add-only kExplicitFiles edit. A
  // concurrent replacement/compaction of a selected file causes TryAgain.
  // Selection includes files between incoming runs and expands transitively
  // until the output has no same-level boundary overlap. Thus it can rewrite
  // much more data than the incoming files contain. Higher sequences win;
  // equal-sequence incoming entries take precedence over existing entries.
  // Selected files must also use self-contained blobs; references to separate
  // blob files return NotSupported.
  bool merge_existing_files = false;

  // Split overlapping destination SSTs at levels > 0 around `range`, keeping
  // their out-of-range data at the same level. Requires a bounded, add-only
  // kExplicitFiles edit and cannot be combined with merge_existing_files.
  // A selected file must contain no point entries or covering range tombstones
  // in `range`; otherwise the edit fails without changing the DB. Files that
  // do not overlap an incoming file's boundaries remain untouched.
  //
  // Incoming files are not rewritten unless merge_incoming_files is also set.
  // Destination splitting rewrites the selected SSTs, preserving effective
  // sequences (including MANIFEST overrides), snapshot-visible history and
  // their other keys. Split outputs and incoming files are installed in one
  // atomic edit. Changed or busy source files fail the edit with TryAgain.
  // Emptiness checks always apply, regardless of probe_straddling_files.
  // Selected SSTs must use self-contained blobs, as in destination merging.
  bool split_existing_files = false;

  // Reject active user snapshots because importing preserved sequences can
  // change their view. False permits add-only kExplicitFiles edits, or bounded
  // kFilesInRange edits with probe_straddling_files enabled. The latter
  // preserve entry sequences, must remove no destination files, and every
  // retained straddler must hold no point entries or range tombstones in the
  // range; otherwise the edit fails. This is an import into a verified empty
  // range, not replacement of existing data. The caller must ensure that old
  // snapshots cannot read the newly imported keyspace, or accept that those
  // snapshots may observe imported data. Deleting destination data requires
  // the default true setting.
  // With a transaction snapshot checker (WritePrepared/WriteUnprepared),
  // imported files must use sequence zero or be normalized to zero while
  // merging: foreign entry sequences have no destination commit metadata.
  // Range replacements in these DBs preserve sequences and probe straddlers.
  // A level_splits-only edit with no additions/deletions preserves snapshots
  // and does not require opting out.
  // Internal flush/compaction snapshots remain pinned for GC but do not cause
  // this check to reject an edit. Conflicting compactions can return TryAgain.
  bool snapshot_consistency = true;
};

// EXPERIMENTAL
//
// A range-scoped edit to one column family. See DB::ApplyLsmEdit().
struct LsmEdit {
  ColumnFamilyHandle* column_family = nullptr;

  // The key range this edit may affect, half-open: `start` inclusive, `limit`
  // exclusive. Every added or explicitly deleted file must lie inside it.
  // Leaving both endpoints unset means the whole column family; setting only
  // one is not supported.
  // With destination merging/splitting, this bounds the original
  // incoming files, not the generated outputs: selected destination files can
  // extend outside it, and their out-of-range keys are retained.
  RangeOpt range;

  // Whether RocksDB derives deletions from `range` or applies the explicit
  // `delete_files` list. In kFilesInRange mode, `delete_files` must be empty
  // and the range's logical contents are replaced by `add_files`. In
  // kExplicitFiles mode, unlisted files inside the range remain present.
  LsmEditDeletionMode deletion_mode = LsmEditDeletionMode::kFilesInRange;

  // Existing files to remove in kExplicitFiles mode. Each file must still be
  // live at the declared level when the edit commits and must be wholly
  // contained in `range`. File numbers must not be repeated.
  std::vector<LsmEditFileDeletion> delete_files;

  // Apply the cuts to every existing SST straddling them at each declared
  // level. Requires kExplicitFiles; range does not restrict these operations.
  // Levels cannot be repeated, cuts must be nonempty and strictly increasing
  // in the CF comparator's order, and level 0 is unsupported. Explicitly
  // deleted files are not rewritten. Cannot be combined with destination
  // merging or the two-boundary split_existing_files option.
  //
  // Incoming files remain separate unless merge_incoming_files is enabled,
  // and must fit the resulting LSM. Splitting does not choose their levels or
  // merge them with existing data. Split pieces,
  // additions and explicit deletions commit atomically. A stale source or a
  // newly straddling destination file returns TryAgain. External blob-file
  // references are unsupported, as in other destination rewrites.
  std::vector<LsmEditLevelSplit> level_splits;

  // Files to add inside `range`, each at its declared level. This may be empty
  // when kExplicitFiles mode removes at least one file or declares
  // level_splits.
  //
  // Fresh global sequences require kFilesInRange, snapshot_consistency=true,
  // no merge_incoming_files, destination range-deletion support, and no
  // destination snapshot checker. Every input must be external SST V2 with
  // original global sequence zero and only sequence-zero entries.
  // Eligible replacements receive fresh global sequences, ordering deeper
  // levels before shallower levels and preserving input order within L0.
  // Straddling files are retained and
  // an internal range-tombstone SST hides their old data. It is placed below
  // every replacement run and above every retained overlapping file; L0 can
  // hold all runs when relocation is allowed. Its sequence is newer than
  // existing data and older than every replacement file. The SST
  // contents are not rewritten. Placement must leave room for the tombstone;
  // relocation can move eligible replacement runs upward when permitted.
  //
  // Other edits preserve every input file's sequence numbers, including mixed
  // edits and DB-generated SSTs that contain only sequence-zero entries.
  // RocksDB validates sequence-number ordering between overlapping added files
  // and surviving live files. Disjoint sequence-number ranges use a
  // metadata-only fast path, but ambiguous pairs require scanning their
  // contents. A file can be scanned once per ambiguous overlapping peer,
  // producing quadratic work in the worst case.
  std::vector<LsmEditFile> add_files;
};

}  // namespace ROCKSDB_NAMESPACE
