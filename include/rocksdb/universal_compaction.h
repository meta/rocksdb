// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <climits>
#include <cstdint>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

//
// Algorithm used to make a compaction request stop picking new files
// into a single compaction run
//
enum CompactionStopStyle {
  kCompactionStopStyleSimilarSize,  // pick files of similar size
  kCompactionStopStyleTotalSize     // total size of picked files > next file
};

class CompactionOptionsUniversal {
 public:
  // Percentage flexibility while comparing file size. If the candidate file(s)
  // size is 1% smaller than the next file's size, then include next file into
  // this candidate set. // Default: 1
  unsigned int size_ratio;

  // The minimum number of files in a single compaction run. Default: 2
  unsigned int min_merge_width;

  // The maximum number of files in a single compaction run. Default: UINT_MAX
  unsigned int max_merge_width;

  // The size amplification is defined as the amount (in percentage) of
  // additional storage needed to store a single byte of data in the database.
  // For example, a size amplification of 2% means that a database that
  // contains 100 bytes of user-data may occupy up to 102 bytes of
  // physical storage. By this definition, a fully compacted database has
  // a size amplification of 0%. Rocksdb uses the following heuristic
  // to calculate size amplification: it assumes that all files excluding
  // the earliest file contribute to the size amplification.
  // Default: 200, which means that a 100 byte database could require up to
  // 300 bytes of storage.
  unsigned int max_size_amplification_percent;

  // If this option is set to be -1 (the default value), all the output files
  // will follow compression type specified.
  //
  // If this option is not negative, we will try to make sure compressed
  // size is just above this value. In normal cases, at least this percentage
  // of data will be compressed.
  // When we are compacting to a new file, here is the criteria whether
  // it needs to be compressed: assuming here are the list of files sorted
  // by generation time:
  //    A1...An B1...Bm C1...Ct
  // where A1 is the newest and Ct is the oldest, and we are going to compact
  // B1...Bm, we calculate the total size of all the files as total_size, as
  // well as the total size of C1...Ct as total_C, the compaction output file
  // will be compressed iff
  //   total_C / total_size < this percentage
  // Default: -1
  int compression_size_percent;

  // The limit on the number of sorted runs. RocksDB will try to keep
  // the number of sorted runs at most this number. While compactions are
  // running, the number of sorted runs may be temporarily higher than
  // this number.
  //
  // Since universal compaction checks if there is compaction to do when
  // the number of sorted runs is at least level0_file_num_compaction_trigger,
  // it is suggested to set level0_file_num_compaction_trigger to be no larger
  // than max_read_amp.
  //
  // Values:
  // -1: special flag to let RocksDB pick default. Currently,
  //  RocksDB will fall back to the behavior before this option is introduced,
  //  which is to use level0_file_num_compaction_trigger as the limit.
  //  This may change in the future to behave as 0 below.
  // 0: Let RocksDB auto-tune. Currently, we determine the max number of
  //  sorted runs based on the current DB size, size_ratio and
  //  write_buffer_size. Note that this is only supported for the default
  //  stop_style kCompactionStopStyleTotalSize. For
  //  kCompactionStopStyleSimilarSize, this behaves as if -1 is configured.
  // N > 0: limit the number of sorted runs to be at most N.
  //  N should be at least the compaction trigger specified by
  //  level0_file_num_compaction_trigger. If 0 < max_read_amp <
  //  level0_file_num_compaction_trigger, Status::NotSupported() will be
  //  returned during DB open.
  // N < -1: Status::NotSupported() will be returned during DB open.
  //
  // Default: -1
  int max_read_amp;

  // The algorithm used to stop picking files into a single compaction run
  // Default: kCompactionStopStyleTotalSize
  CompactionStopStyle stop_style;

  // Option to optimize the universal multi level compaction by enabling
  // trivial move for non overlapping files.
  // Default: false
  bool allow_trivial_move;

  // EXPERIMENTAL
  // If true, try to limit compaction size under max_compaction_bytes.
  // This might cause higher write amplification, but can prevent some
  // problem caused by large compactions.
  // Must be false when the compaction filter or its factory places output by
  // user key (CompactionFilter::OutputPlacementMode::kByUserKey), because
  // placement writes the hot keys back to the proximal level, so incremental
  // size amplification would pick the same files again and again. DB open,
  // column family creation and SetOptions() return NotSupported otherwise.
  // Default: false
  bool incremental;

  // If true, auto universal compaction picking will adjust to minimize locking
  // of input files when bottom priority compactions are waiting to run. This
  // can increase the likelihood of existing L0s being selected for compaction,
  // thereby improving write stall and reducing read regression. It may increase
  // the overrall write amplification and compaction load on low priority
  // threads.
  //
  // Default: true (enabled)
  //
  // This options does not apply to manual compactions.
  //
  // This option is temporary in case turning on this feature causes problems
  // and users need to undo it quickly. This option is planned for removal in
  // the near future with default value set to true.
  //
  // Dynamically changeable through the SetOptions() API.
  bool reduce_file_locking;

  // Only takes effect when preclude_last_level_data_seconds > 0 and
  // num_levels > 2, the configuration in which non-incremental size
  // amplification compaction already leaves the last level out. If true, size
  // ratio compactions (CompactionReason::kUniversalSizeRatio) and sorted run
  // count compactions (CompactionReason::kUniversalSortedRunNum) also leave the
  // last level out: they stop before it and write their output to the proximal
  // level. As a last resort, when one more sorted run would reach
  // level0_slowdown_writes_trigger or level0_stop_writes_trigger and no
  // periodic, size amplification, size ratio or sorted run count compaction
  // was picked, these compactions are picked as if this option were false,
  // ahead of deletion-triggered and read-triggered compactions. That is the
  // condition on which DB::Flush() waits by default, so the option does not
  // keep the last level out of the only compaction that could end the wait.
  // With level0_slowdown_writes_trigger close to
  // level0_file_num_compaction_trigger, the last level is then often allowed
  // back in. Other compactions that can include the last level, such as
  // periodic, deletion-triggered, read-triggered, incremental size
  // amplification and manual compactions, are not affected.
  //
  // Without this option, once the proximal level holds about as much data as
  // the last level, a size ratio compaction merges the two and rewrites the
  // whole last level, even though most of the proximal level data is too new
  // to be placed there. This option trades that write amplification for
  // space: data that becomes old enough for the last level can stay in the
  // proximal level until a compaction that includes the last level runs, such
  // as a periodic compaction (periodic_compaction_seconds). Without one, it can
  // stay there indefinitely.
  //
  // Default: false
  //
  // Dynamically changeable through the SetOptions() API.
  bool skip_last_level_in_sorted_run_reduction;

  // Default set of parameters
  CompactionOptionsUniversal()
      : size_ratio(1),
        min_merge_width(2),
        max_merge_width(UINT_MAX),
        max_size_amplification_percent(200),
        compression_size_percent(-1),
        max_read_amp(-1),
        stop_style(kCompactionStopStyleTotalSize),
        allow_trivial_move(false),
        incremental(false),
        reduce_file_locking(true),
        skip_last_level_in_sorted_run_reduction(false) {}

  bool operator==(const CompactionOptionsUniversal& rhs) const = default;
};

}  // namespace ROCKSDB_NAMESPACE
