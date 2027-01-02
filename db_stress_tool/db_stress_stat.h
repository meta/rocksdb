//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once
#include <cinttypes>
#include <cstdio>
#include <memory>
#include <queue>
#include <string>
#include <unordered_set>

#include "monitoring/histogram.h"
#include "port/port.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/snapshot.h"
#include "rocksdb/statistics.h"
#include "rocksdb/system_clock.h"
#include "util/gflags_compat.h"
#include "util/mutexlock.h"
#include "util/random.h"

DECLARE_bool(histogram);
DECLARE_bool(progress_reports);

namespace ROCKSDB_NAMESPACE {

class Stats {
 private:
  uint64_t start_ = 0;
  uint64_t finish_ = 0;
  double seconds_ = 0;
  long done_ = 0;
  long gets_ = 0;
  long prefixes_ = 0;
  long writes_ = 0;
  long deletes_ = 0;
  size_t single_deletes_ = 0;
  long iterator_size_sums_ = 0;
  long founds_ = 0;
  long iterations_ = 0;
  long range_deletions_ = 0;
  long covered_by_range_deletions_ = 0;
  // These counters track whole-CF replacements that keep the old data for
  // older snapshots (--ingest_external_file_whole_cf_one_in): successful calls,
  // calls with more than one column family, column families replaced, calls
  // given up after retryable errors, and attempts skipped before the call (a
  // pending key, new data with no key for a column family, or a check before
  // the call that failed or was skipped).
  long whole_cf_calls_ = 0;
  long whole_cf_group_calls_ = 0;
  long whole_cf_replaced_cfs_ = 0;
  long whole_cf_gave_up_ = 0;
  long whole_cf_skipped_ = 0;
  // These counters track snapshot checks in MaybeReleaseSnapshots() of
  // snapshots taken before a whole-CF replacement of the column family they
  // check, and how many of them also compared the full key set of the default
  // column family, when the default column family was also replaced after the
  // snapshot. Both counts are approximate. They can miss a snapshot taken
  // during a call, after the call's own snapshot but before the commit, which
  // also reads the old data. They can also count a check that no replacement
  // affected.
  long whole_cf_snapshot_checks_ = 0;
  long whole_cf_key_set_checks_ = 0;
  long errors_ = 0;
  long verified_errors_ = 0;
  long num_compact_files_succeed_ = 0;
  long num_compact_files_failed_ = 0;
  // Batched MultiGet calls without ReadOptions::snapshot (BatchedOps with
  // test_batches_snapshots): calls made, calls whose values were checked for
  // consistency, and calls skipped because every key returned TryAgain. They
  // show how much of the implicit-snapshot check really ran.
  long implicit_snapshot_multigets_ = 0;
  long implicit_snapshot_multigets_checked_ = 0;
  long implicit_snapshot_multigets_skipped_ = 0;
  int next_report_ = 0;
  size_t bytes_ = 0;
  uint64_t last_op_finish_ = 0;
  HistogramImpl hist_;

 public:
  Stats() {}

  void Start() {
    next_report_ = 100;
    hist_.Clear();
    done_ = 0;
    gets_ = 0;
    prefixes_ = 0;
    writes_ = 0;
    deletes_ = 0;
    single_deletes_ = 0;
    iterator_size_sums_ = 0;
    founds_ = 0;
    iterations_ = 0;
    range_deletions_ = 0;
    covered_by_range_deletions_ = 0;
    whole_cf_calls_ = 0;
    whole_cf_group_calls_ = 0;
    whole_cf_replaced_cfs_ = 0;
    whole_cf_gave_up_ = 0;
    whole_cf_skipped_ = 0;
    whole_cf_snapshot_checks_ = 0;
    whole_cf_key_set_checks_ = 0;
    errors_ = 0;
    verified_errors_ = 0;
    bytes_ = 0;
    seconds_ = 0;
    num_compact_files_succeed_ = 0;
    num_compact_files_failed_ = 0;
    implicit_snapshot_multigets_ = 0;
    implicit_snapshot_multigets_checked_ = 0;
    implicit_snapshot_multigets_skipped_ = 0;
    start_ = SystemClock::Default()->NowMicros();
    last_op_finish_ = start_;
    finish_ = start_;
  }

  void Merge(const Stats& other) {
    hist_.Merge(other.hist_);
    done_ += other.done_;
    gets_ += other.gets_;
    prefixes_ += other.prefixes_;
    writes_ += other.writes_;
    deletes_ += other.deletes_;
    single_deletes_ += other.single_deletes_;
    iterator_size_sums_ += other.iterator_size_sums_;
    founds_ += other.founds_;
    iterations_ += other.iterations_;
    range_deletions_ += other.range_deletions_;
    covered_by_range_deletions_ = other.covered_by_range_deletions_;
    whole_cf_calls_ += other.whole_cf_calls_;
    whole_cf_group_calls_ += other.whole_cf_group_calls_;
    whole_cf_replaced_cfs_ += other.whole_cf_replaced_cfs_;
    whole_cf_gave_up_ += other.whole_cf_gave_up_;
    whole_cf_skipped_ += other.whole_cf_skipped_;
    whole_cf_snapshot_checks_ += other.whole_cf_snapshot_checks_;
    whole_cf_key_set_checks_ += other.whole_cf_key_set_checks_;
    errors_ += other.errors_;
    verified_errors_ += other.verified_errors_;
    bytes_ += other.bytes_;
    seconds_ += other.seconds_;
    num_compact_files_succeed_ += other.num_compact_files_succeed_;
    num_compact_files_failed_ += other.num_compact_files_failed_;
    implicit_snapshot_multigets_ += other.implicit_snapshot_multigets_;
    implicit_snapshot_multigets_checked_ +=
        other.implicit_snapshot_multigets_checked_;
    implicit_snapshot_multigets_skipped_ +=
        other.implicit_snapshot_multigets_skipped_;
    if (other.start_ < start_) {
      start_ = other.start_;
    }
    if (other.finish_ > finish_) {
      finish_ = other.finish_;
    }
  }

  void Stop() {
    finish_ = SystemClock::Default()->NowMicros();
    seconds_ = (finish_ - start_) * 1e-6;
  }

  void FinishedSingleOp() {
    if (FLAGS_histogram) {
      auto now = SystemClock::Default()->NowMicros();
      auto micros = now - last_op_finish_;
      hist_.Add(micros);
      if (micros > 20000) {
        fprintf(stdout, "long op: %" PRIu64 " micros%30s\r", micros, "");
      }
      last_op_finish_ = now;
    }

    done_++;
    if (FLAGS_progress_reports) {
      if (done_ >= next_report_) {
        if (next_report_ < 1000) {
          next_report_ += 100;
        } else if (next_report_ < 5000) {
          next_report_ += 500;
        } else if (next_report_ < 10000) {
          next_report_ += 1000;
        } else if (next_report_ < 50000) {
          next_report_ += 5000;
        } else if (next_report_ < 100000) {
          next_report_ += 10000;
        } else if (next_report_ < 500000) {
          next_report_ += 50000;
        } else {
          next_report_ += 100000;
        }
        fprintf(stdout, "... finished %ld ops%30s\r", done_, "");
      }
    }
  }

  void AddBytesForWrites(long nwrites, size_t nbytes) {
    writes_ += nwrites;
    bytes_ += nbytes;
  }

  void AddGets(long ngets, long nfounds) {
    founds_ += nfounds;
    gets_ += ngets;
  }

  void AddPrefixes(long nprefixes, long count) {
    prefixes_ += nprefixes;
    iterator_size_sums_ += count;
  }

  void AddIterations(long n) { iterations_ += n; }

  void AddDeletes(long n) { deletes_ += n; }

  void AddSingleDeletes(size_t n) { single_deletes_ += n; }

  void AddRangeDeletions(long n) { range_deletions_ += n; }

  void AddCoveredByRangeDeletions(long n) { covered_by_range_deletions_ += n; }

  void AddWholeCfReplacement(size_t num_cfs) {
    ++whole_cf_calls_;
    if (num_cfs > 1) {
      ++whole_cf_group_calls_;
    }
    whole_cf_replaced_cfs_ += static_cast<long>(num_cfs);
  }

  void AddWholeCfGaveUp() { ++whole_cf_gave_up_; }

  void AddWholeCfSkipped() { ++whole_cf_skipped_; }

  // Returns the number of such checks of this thread so far.
  long AddWholeCfSnapshotCheck(bool key_set) {
    if (key_set) {
      ++whole_cf_key_set_checks_;
    }
    return ++whole_cf_snapshot_checks_;
  }

  void AddErrors(long n) { errors_ += n; }

  void AddVerifiedErrors(long n) { verified_errors_ += n; }

  void AddNumCompactFilesSucceed(long n) { num_compact_files_succeed_ += n; }

  void AddNumCompactFilesFailed(long n) { num_compact_files_failed_ += n; }

  void AddImplicitSnapshotMultiGets(long n) {
    implicit_snapshot_multigets_ += n;
  }

  void AddImplicitSnapshotMultiGetsChecked(long n) {
    implicit_snapshot_multigets_checked_ += n;
  }

  void AddImplicitSnapshotMultiGetsSkipped(long n) {
    implicit_snapshot_multigets_skipped_ += n;
  }

  void Report(const char* name) {
    std::string extra;
    if (bytes_ < 1 || done_ < 1) {
      fprintf(stderr, "No writes or ops?\n");
      return;
    }

    double elapsed = (finish_ - start_) * 1e-6;
    double bytes_mb = bytes_ / 1048576.0;
    double rate = bytes_mb / elapsed;
    double throughput = (double)done_ / elapsed;

    // Lock stdout so multi-DB reports don't interleave.
    static port::Mutex report_mutex;
    MutexLock l(&report_mutex);
    fprintf(stdout, "%-12s: ", name);
    fprintf(stdout, "%.3f micros/op %ld ops/sec\n", seconds_ * 1e6 / done_,
            (long)throughput);
    fprintf(stdout, "%-12s: Wrote %.2f MB (%.2f MB/sec) (%ld%% of %ld ops)\n",
            "", bytes_mb, rate, (100 * writes_) / done_, done_);
    fprintf(stdout, "%-12s: Wrote %ld times\n", "", writes_);
    fprintf(stdout, "%-12s: Deleted %ld times\n", "", deletes_);
    fprintf(stdout, "%-12s: Single deleted %" ROCKSDB_PRIszt " times\n", "",
            single_deletes_);
    fprintf(stdout, "%-12s: %ld read and %ld found the key\n", "", gets_,
            founds_);
    fprintf(stdout, "%-12s: Prefix scanned %ld times\n", "", prefixes_);
    fprintf(stdout, "%-12s: Iterator size sum is %ld\n", "",
            iterator_size_sums_);
    fprintf(stdout, "%-12s: Iterated %ld times\n", "", iterations_);
    fprintf(stdout, "%-12s: Deleted %ld key-ranges\n", "", range_deletions_);
    fprintf(stdout, "%-12s: Range deletions covered %ld keys\n", "",
            covered_by_range_deletions_);
    // Only runs with whole-CF replacement calls print these lines, so the
    // report of other runs keeps its format.
    if (whole_cf_calls_ > 0 || whole_cf_gave_up_ > 0 || whole_cf_skipped_ > 0) {
      fprintf(stdout,
              "%-12s: Whole-CF replacements: %ld calls, %ld multi-CF calls, "
              "%ld column families, %ld given up, %ld skipped\n",
              "", whole_cf_calls_, whole_cf_group_calls_,
              whole_cf_replaced_cfs_, whole_cf_gave_up_, whole_cf_skipped_);
      fprintf(stdout,
              "%-12s: Snapshots checked across a whole-CF replacement: %ld, "
              "with the full key set: %ld\n",
              "", whole_cf_snapshot_checks_, whole_cf_key_set_checks_);
    }

    fprintf(stdout, "%-12s: Got errors %ld times\n", "", errors_);
    fprintf(stdout, "%-12s: %ld CompactFiles() succeed\n", "",
            num_compact_files_succeed_);
    fprintf(stdout, "%-12s: %ld CompactFiles() did not succeed\n", "",
            num_compact_files_failed_);
    if (implicit_snapshot_multigets_ > 0) {
      fprintf(stdout,
              "%-12s: MultiGet without snapshot: %ld called, %ld checked, %ld "
              "skipped (every key TryAgain)\n",
              "", implicit_snapshot_multigets_,
              implicit_snapshot_multigets_checked_,
              implicit_snapshot_multigets_skipped_);
    }

    if (FLAGS_histogram) {
      fprintf(stdout, "Microseconds per op:\n%s\n", hist_.ToString().c_str());
    }
    fflush(stdout);
  }
};
}  // namespace ROCKSDB_NAMESPACE
