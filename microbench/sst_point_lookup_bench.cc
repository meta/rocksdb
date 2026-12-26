//  Copyright (c) Meta Platforms, Inc. and affiliates.
//
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Microbenchmark for SstPointLookup (include/rocksdb/coro_db.h), a point
// lookup in one SstFileReader that runs on the calling thread and hands off
// to the read executor only on a data block miss.
//
// Background: a server that reads point keys from one SST with coroutines has
// two executors. Request handlers run on the caller executor. Storage reads
// run on the FileSystem read executor (called E below), because an io_uring
// read can be submitted only from an EventBase thread of E. This benchmark
// compares these ways to run one lookup:
// - base: CoroDB::CoGet(). The whole lookup runs on E.
// - control: a synchronous SstFileReader::Get() with
//   read_tier=kBlockCacheTier on the caller. Only when it returns Incomplete,
//   the caller runs CoGet(), which repeats the lookup on E.
// - control_coframe: the control, but the probe runs inside one coroutine
//   frame that the job awaits, made like the CoGet() frame (a static function
//   that returns folly::coro::Task<Status>, created before it is awaited, so
//   its frame is heap-allocated as CoGet()'s frames are). It measures the
//   cost of that one frame on a hit. A CoGet() block cache hit allocates
//   several coroutine frames and makes two executor hops, so this mode gives a
//   lower bound of the coroutine cost, not the cost of CoGet().
// - control_coframe_stats: control_coframe plus the per-lookup
//   CoroutineStatsContextScope that CoGet() creates.
// - f2_sync_entry: SstPointLookup (include/rocksdb/coro_db.h). The mode name
//   is a run label, not a RocksDB term. Get() runs the lookup
//   synchronously on the caller. Only when it returns false, the job awaits
//   ReadPending(), which reads on E. Each job owns one SstPointLookup.
//   "f2_sync_done" counts the lookups that Get() finished, and "f2_pending"
//   counts the awaited ReadPending() tasks; their sum is the number of
//   lookups.
//
// One process runs one mode and one workload, so that every mode uses the same
// binary, SST, keys, cache size, thread counts and I/O settings.
//
// SST layout: --num_keys keys "k000000000000" etc. with even numbers only,
// values of --value_size bytes, no compression, a Bloom filter with 10 bits
// per key, and cache_index_and_filter_blocks=false, so the filter and the
// index stay in memory. An odd number is an absent key.
//
// Workloads (--workload):
// - warm: present keys from the hot set (the first --hot_keys present keys).
//   The hot set is read once before the measurement, so all lookups are block
//   cache hits when the hot set fits in the block cache.
// - bloom_neg: 90% absent keys (most are rejected by the Bloom filter) and 10%
//   warm hot-set keys.
// - cold: present keys from the whole file.
// - fp_absent: absent keys that pass the Bloom filter (false positives), so
//   each lookup needs its candidate data block. The keys are found before the
//   measurement.
// - mixed: 90% absent, 9% warm hot-set keys and 1% keys outside the hot set.
//   When --hot_keys covers the whole file, the 1% are hot-set keys too.
// The 90% absent share in bloom_neg and mixed models a server whose lookups
// are mostly Bloom filter rejections. The shares are chosen for this
// benchmark, not measured from a real workload.
// cold and fp_absent, and the reads in bloom_neg and mixed of blocks that are
// not cached, reach storage only with a block cache much smaller than the SST
// (--block_cache_mb). With the default 1 GB cache they run from memory once
// the warmup or the run has loaded the blocks.
//
// SST file: the benchmark uses one SST in --db_path. Its name holds
// --num_keys, --value_size and --block_size, for example
// late_handoff_bench_1000000_100_4096.sst with the default values. --create=1
// (the default) writes the file on every run. --create=0 reuses the file with
// the same three values, and writes it when it is missing.
//
// Output: one line of key=value pairs. CPU time comes from getrusage() for the
// process and from the CPU clocks of the caller and E threads. "async_reads"
// counts SubmitReadAsync() calls on the SST file, which run on the read
// executor, and "sync_reads" counts Read() calls and MultiRead() requests
// from any thread. The benchmark cannot see executor dispatches directly;
// "e_dispatch_derived" is derived from other counts, see PrintResult(). A
// lookup of an absent key can read two data blocks: when the first block it
// reads has no key at or after the target, the lookup goes on to the next
// block. So on the workloads with absent keys (bloom_neg, fp_absent and
// mixed), "async_reads" can exceed the number of lookups that went to E, and
// "e_dispatch_derived" counts dispatches, not reads.
//
// Instructions per lookup: create the SST first (a --create=0 run still
// creates a missing SST), then run each mode and workload pair twice under
// `perf stat -e instructions` with --create=0 and two --duration_sec values,
// and divide the instruction difference by the "lookups" difference. Setup
// cancels out, and the warmup, which runs for a fixed time, cancels out on
// average. The result still includes the benchmark's own work for each lookup
// (making the key, picking it, timing it and recording the latency) and the
// final sort of the latencies. This work is nearly the same in every mode: the
// mode check differs by a few instructions, and the sort cost per lookup grows
// with the log of the number of lookups. So compare modes by differences, not
// ratios.

#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <limits>
#include <string>

#if USE_COROUTINES
#include <pthread.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <ctime>
#include <exception>
#include <functional>
#include <memory>
#include <set>
#include <stdexcept>
#include <vector>

#include "folly/coro/Baton.h"
#include "folly/coro/Task.h"
#include "folly/executors/IOThreadPoolExecutor.h"
#include "folly/futures/Future.h"
#include "folly/io/async/EventBase.h"
#include "rocksdb/cache.h"
#include "rocksdb/coro_db.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/iostats_context.h"
#include "rocksdb/options.h"
#include "rocksdb/perf_level.h"
#include "rocksdb/sst_file_reader.h"
#include "rocksdb/sst_file_writer.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "util/coro_stats_util.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace {

struct Flags {
  std::string db_path;
  std::string mode = "f2_sync_entry";
  std::string workload = "warm";
  int64_t num_keys = 1000000;
  int64_t hot_keys = 10000;
  int value_size = 100;
  int block_size = 4096;
  int64_t block_cache_mb = 1024;
  int callers = 4;
  int e_threads = 2;
  int concurrency = 16;
  // Length of the measured phase, from 0.001 to 1000000 seconds. Memory grows
  // with the number of lookups: each measured lookup keeps its 8-byte latency
  // in its job's vector until the run ends, and the merge copies it into one
  // vector. With the spare capacity of growing vectors, a run needs about 24
  // to 40 bytes per lookup (an estimate), and about twice that with --qps,
  // which also keeps the start lateness. Keep this short for modes that make
  // many lookups per second.
  double duration_sec = 10;
  double warmup_sec = 2;
  int64_t qps = 0;
  bool direct_io = true;
  bool create = true;
  // Sets PerfLevel::kDisable and IOStatsContext::disable_iostats on every
  // caller and read executor thread, in every mode, so that no mode pays for
  // perf and IO stats counting. On by default, so that every mode runs with
  // stats off.
  bool disable_perf_stats = true;
  // Set by ParseFlagValues() for a flag it does not know.
  std::string unknown_flag;
  uint32_t seed = 301;
};

bool ParseFlag(const char* arg, const char* name, std::string* value) {
  const size_t len = strlen(name);
  if (strncmp(arg, "--", 2) != 0 || strncmp(arg + 2, name, len) != 0 ||
      arg[2 + len] != '=') {
    return false;
  }
  *value = arg + 3 + len;
  return true;
}

[[noreturn]] void ThrowBadValue(const char* name, const std::string& v,
                                const char* expected) {
  throw std::invalid_argument(std::string("--") + name + "=" + v + " is not " +
                              expected);
}

// Parses all of `v` as a base-10 integer from `min` to `max`. std::stoll()
// alone stops at the first character that is not a digit, so "2e5" would
// parse as 2; the check of `pos` rejects that.
int64_t ParseInt(const char* name, const std::string& v, int64_t min,
                 int64_t max, const char* expected) {
  size_t pos = 0;
  int64_t out = 0;
  try {
    out = std::stoll(v, &pos);
  } catch (const std::exception&) {
    ThrowBadValue(name, v, expected);
  }
  if (pos != v.size() || out < min || out > max) {
    ThrowBadValue(name, v, expected);
  }
  return out;
}

int64_t ParseInt64(const char* name, const std::string& v) {
  return ParseInt(name, v, std::numeric_limits<int64_t>::min(),
                  std::numeric_limits<int64_t>::max(), "a 64-bit integer");
}

int ParseInt32(const char* name, const std::string& v) {
  return static_cast<int>(ParseInt(name, v, std::numeric_limits<int>::min(),
                                   std::numeric_limits<int>::max(),
                                   "a 32-bit integer"));
}

// Parses all of `v` as a number. ValidateFlags() checks the range, which also
// rejects "inf" and "nan".
double ParseDouble(const char* name, const std::string& v) {
  size_t pos = 0;
  double out = 0;
  try {
    out = std::stod(v, &pos);
  } catch (const std::exception&) {
    ThrowBadValue(name, v, "a number");
  }
  if (pos != v.size()) {
    ThrowBadValue(name, v, "a number");
  }
  return out;
}

bool ParseBool(const char* name, const std::string& v) {
  if (v == "1" || v == "true") {
    return true;
  }
  if (v == "0" || v == "false") {
    return false;
  }
  ThrowBadValue(name, v, "0, 1, false or true");
}

void ParseFlagValues(int argc, char** argv, Flags* flags);
bool ValidateFlags(const Flags& flags);

bool ParseFlags(int argc, char** argv, Flags* flags) {
  try {
    ParseFlagValues(argc, argv, flags);
  } catch (const std::exception& e) {
    fprintf(stderr, "bad flag value: %s\n", e.what());
    return false;
  }
  if (!flags->unknown_flag.empty()) {
    fprintf(stderr, "unknown flag: %s\n", flags->unknown_flag.c_str());
    return false;
  }
  return ValidateFlags(*flags);
}

// Parses the flags. The Parse*() helpers throw on a bad value.
void ParseFlagValues(int argc, char** argv, Flags* flags) {
  for (int i = 1; i < argc; ++i) {
    std::string v;
    const char* a = argv[i];
    if (ParseFlag(a, "db_path", &v)) {
      flags->db_path = v;
    } else if (ParseFlag(a, "mode", &v)) {
      flags->mode = v;
    } else if (ParseFlag(a, "workload", &v)) {
      flags->workload = v;
    } else if (ParseFlag(a, "num_keys", &v)) {
      flags->num_keys = ParseInt64("num_keys", v);
    } else if (ParseFlag(a, "hot_keys", &v)) {
      flags->hot_keys = ParseInt64("hot_keys", v);
    } else if (ParseFlag(a, "value_size", &v)) {
      flags->value_size = ParseInt32("value_size", v);
    } else if (ParseFlag(a, "block_size", &v)) {
      flags->block_size = ParseInt32("block_size", v);
    } else if (ParseFlag(a, "block_cache_mb", &v)) {
      flags->block_cache_mb = ParseInt64("block_cache_mb", v);
    } else if (ParseFlag(a, "callers", &v)) {
      flags->callers = ParseInt32("callers", v);
    } else if (ParseFlag(a, "e_threads", &v)) {
      flags->e_threads = ParseInt32("e_threads", v);
    } else if (ParseFlag(a, "concurrency", &v)) {
      flags->concurrency = ParseInt32("concurrency", v);
    } else if (ParseFlag(a, "duration_sec", &v)) {
      flags->duration_sec = ParseDouble("duration_sec", v);
    } else if (ParseFlag(a, "warmup_sec", &v)) {
      flags->warmup_sec = ParseDouble("warmup_sec", v);
    } else if (ParseFlag(a, "qps", &v)) {
      flags->qps = ParseInt64("qps", v);
    } else if (ParseFlag(a, "direct_io", &v)) {
      flags->direct_io = ParseBool("direct_io", v);
    } else if (ParseFlag(a, "disable_perf_stats", &v)) {
      flags->disable_perf_stats = ParseBool("disable_perf_stats", v);
    } else if (ParseFlag(a, "create", &v)) {
      flags->create = ParseBool("create", v);
    } else if (ParseFlag(a, "seed", &v)) {
      flags->seed = static_cast<uint32_t>(
          ParseInt("seed", v, 0, std::numeric_limits<uint32_t>::max(),
                   "an unsigned 32-bit integer"));
    } else {
      flags->unknown_flag = a;
      return;
    }
  }
}

bool ValidateFlags(const Flags& flags_in) {
  const Flags* flags = &flags_in;
  if (flags->workload != "warm" && flags->workload != "bloom_neg" &&
      flags->workload != "cold" && flags->workload != "fp_absent" &&
      flags->workload != "mixed") {
    fprintf(stderr,
            "--workload must be warm, bloom_neg, cold, fp_absent or mixed\n");
    return false;
  }
  if (flags->num_keys < 1 || flags->hot_keys < 1 || flags->callers < 1 ||
      flags->e_threads < 1 || flags->concurrency < 1 || flags->qps < 0) {
    fprintf(stderr,
            "--num_keys, --hot_keys, --callers, --e_threads and --concurrency "
            "must be at least 1, and --qps must not be negative\n");
    return false;
  }
  // ThreadClocks() and RunPhase() call getEventBase() up to 8 times per thread
  // and count the calls in an int, which overflows above INT_MAX / 8 threads.
  constexpr int kMaxThreads = std::numeric_limits<int>::max() / 8;
  if (flags->callers > kMaxThreads) {
    fprintf(stderr, "bad flag value: --callers=%d is more than %d\n",
            flags->callers, kMaxThreads);
    return false;
  }
  if (flags->e_threads > kMaxThreads) {
    fprintf(stderr, "bad flag value: --e_threads=%d is more than %d\n",
            flags->e_threads, kMaxThreads);
    return false;
  }
  // RunPhase() runs callers * concurrency jobs and keeps the count in an int.
  const int64_t jobs = int64_t{flags->callers} * flags->concurrency;
  if (jobs > std::numeric_limits<int>::max()) {
    fprintf(stderr,
            "bad flag value: --callers times --concurrency is %" PRId64
            ", more than %d\n",
            jobs, std::numeric_limits<int>::max());
    return false;
  }
  // With --qps, each job starts a lookup every jobs / qps seconds, counted in
  // whole nanoseconds. A --qps above 1e9 times the job count makes that
  // interval 0 ns, and the run would then be a saturation run.
  if (flags->qps > 1000000000LL * jobs) {
    fprintf(stderr,
            "bad flag value: --qps=%" PRId64
            " is more than 1e9 times --callers times --concurrency (%" PRId64
            ")\n",
            flags->qps, jobs);
    return false;
  }
  // Reject values that break the run instead of measuring it. A negative
  // --value_size makes the std::string in WriteSst() throw. Setup() shifts
  // --block_cache_mb left by 20 bits into a size_t, so the value must fit
  // after the shift. A --block_size of 0 has no useful meaning here.
  if (flags->value_size < 0 || flags->block_size < 1 ||
      flags->block_cache_mb < 0 ||
      static_cast<uint64_t>(flags->block_cache_mb) >
          (std::numeric_limits<size_t>::max() >> 20)) {
    fprintf(stderr,
            "--value_size must not be negative, --block_cache_mb must be "
            "from 0 to SIZE_MAX / 1 MB and --block_size must be at least 1\n");
    return false;
  }
  // RunPhase() converts --duration_sec and --warmup_sec to a 64-bit
  // nanosecond count. A value above 1e6 seconds (about 11.6 days) is far
  // longer than any useful run, and it stays far below the overflow of that
  // count (about 292 years). A value below 1 ms is a likely mistake, and below
  // 1 ns it would round to 0 ns, a phase with no lookups. A --warmup_sec of 0
  // skips the warmup. The negated compares also reject NaN and infinity.
  if (!(flags->duration_sec >= 1e-3 && flags->duration_sec <= 1e6)) {
    fprintf(stderr,
            "bad flag value: --duration_sec=%g is not from 0.001 to 1000000\n",
            flags->duration_sec);
    return false;
  }
  if (!(flags->warmup_sec == 0 ||
        (flags->warmup_sec >= 1e-3 && flags->warmup_sec <= 1e6))) {
    fprintf(stderr,
            "bad flag value: --warmup_sec=%g is not 0 and not from 0.001 to "
            "1000000\n",
            flags->warmup_sec);
    return false;
  }
  if (flags->mode != "base" && flags->mode != "control" &&
      flags->mode != "control_coframe" &&
      flags->mode != "control_coframe_stats" &&
      flags->mode != "f2_sync_entry") {
    fprintf(stderr,
            "--mode must be base, control, control_coframe, "
            "control_coframe_stats or f2_sync_entry\n");
    return false;
  }
  return true;
}

std::string KeyAt(int64_t i) {
  char buf[24];
  snprintf(buf, sizeof(buf), "k%012" PRId64, i);
  return buf;
}

// Counts the reads of every random-access file opened through this FileSystem.
// The counts are the "physical read" evidence of the benchmark: with direct
// I/O, every read reaches the device.
std::atomic<uint64_t> g_async_reads{0};
std::atomic<uint64_t> g_async_read_fallbacks{0};
std::atomic<uint64_t> g_sync_reads{0};

class CountingRandomAccessFile : public FSRandomAccessFileOwnerWrapper {
 public:
  explicit CountingRandomAccessFile(std::unique_ptr<FSRandomAccessFile>&& t)
      : FSRandomAccessFileOwnerWrapper(std::move(t)) {}

  IOStatus Read(uint64_t offset, size_t n, const IOOptions& options,
                Slice* result, char* scratch,
                IODebugContext* dbg) const override {
    g_sync_reads.fetch_add(1, std::memory_order_relaxed);
    return target()->Read(offset, n, options, result, scratch, dbg);
  }

  IOStatus MultiRead(FSReadRequest* reqs, size_t num_reqs,
                     const IOOptions& options, IODebugContext* dbg) override {
    g_sync_reads.fetch_add(num_reqs, std::memory_order_relaxed);
    return target()->MultiRead(reqs, num_reqs, options, dbg);
  }

  bool SubmitReadAsync(FSReadRequest& req, const IOOptions& opts,
                       std::function<void(FSReadRequest&)> cb,
                       IODebugContext* dbg) override {
    g_async_reads.fetch_add(1, std::memory_order_relaxed);
    const bool submitted =
        target()->SubmitReadAsync(req, opts, std::move(cb), dbg);
    if (!submitted) {
      g_async_read_fallbacks.fetch_add(1, std::memory_order_relaxed);
    }
    return submitted;
  }
};

class CountingFileSystem : public FileSystemWrapper {
 public:
  explicit CountingFileSystem(const std::shared_ptr<FileSystem>& target)
      : FileSystemWrapper(target) {}
  const char* Name() const override { return "CountingFileSystem"; }

  IOStatus NewRandomAccessFile(const std::string& fname,
                               const FileOptions& file_opts,
                               std::unique_ptr<FSRandomAccessFile>* result,
                               IODebugContext* dbg) override {
    std::unique_ptr<FSRandomAccessFile> file;
    IOStatus s = target()->NewRandomAccessFile(fname, file_opts, &file, dbg);
    if (s.ok()) {
      result->reset(new CountingRandomAccessFile(std::move(file)));
    }
    return s;
  }
};

uint64_t ThreadCpuNanos(clockid_t clock) {
  struct timespec ts{};
  if (clock_gettime(clock, &ts) != 0) {
    return 0;
  }
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

uint64_t ProcessCpuMicros() {
  struct rusage usage{};
  if (getrusage(RUSAGE_SELF, &usage) != 0) {
    return 0;
  }
  return static_cast<uint64_t>(usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) *
             1000000ULL +
         static_cast<uint64_t>(usage.ru_utime.tv_usec + usage.ru_stime.tv_usec);
}

// Returns the CPU clocks of the threads of `executor`. getEventBase() picks
// the EventBases round-robin, so asking several times per thread reaches all
// of them. With `disable_perf_stats`, it also sets PerfLevel::kDisable and
// IOStatsContext::disable_iostats on each thread.
std::vector<clockid_t> ThreadClocks(folly::IOExecutor* executor, int threads,
                                    bool disable_perf_stats) {
  std::set<folly::EventBase*> seen;
  std::vector<clockid_t> clocks;
  for (int i = 0; i < threads * 8; ++i) {
    folly::EventBase* evb = executor->getEventBase();
    if (!seen.insert(evb).second) {
      continue;
    }
    clockid_t clock = CLOCK_THREAD_CPUTIME_ID;
    int rc = 0;
    evb->runInEventBaseThreadAndWait([&clock, &rc, disable_perf_stats] {
      rc = pthread_getcpuclockid(pthread_self(), &clock);
      if (disable_perf_stats) {
        SetPerfLevel(PerfLevel::kDisable);
        get_iostats_context()->disable_iostats = true;
      }
    });
    if (rc != 0) {
      fprintf(stderr, "pthread_getcpuclockid failed: %d\n", rc);
      continue;
    }
    clocks.push_back(clock);
  }
  return clocks;
}

uint64_t SumCpuNanos(const std::vector<clockid_t>& clocks) {
  uint64_t total = 0;
  for (clockid_t clock : clocks) {
    total += ThreadCpuNanos(clock);
  }
  return total;
}

class Bench {
 public:
  explicit Bench(const Flags& flags) : flags_(flags) {}

  int Run() {
    if (!Setup()) {
      return 1;
    }
    // Warm up, then measure. The warmup also fills the block cache for the
    // cold workload, so the measurement sees the steady-state hit rate.
    RunPhase(flags_.warmup_sec, /*record=*/false, flags_.seed);
    const Status reset = statistics_->Reset();
    if (!reset.ok()) {
      fprintf(stderr, "statistics reset error: %s\n", reset.ToString().c_str());
      caller_executor_->join();
      return 1;
    }
    g_async_reads = 0;
    g_async_read_fallbacks = 0;
    g_sync_reads = 0;
    // The printed `errors` count covers the measured phase only, but a warmup
    // error still makes the run exit 1.
    const uint64_t warmup_errors = errors_.exchange(0);
    const uint64_t caller_cpu0 = SumCpuNanos(caller_clocks_);
    const uint64_t e_cpu0 = SumCpuNanos(e_clocks_);
    const uint64_t process_cpu0 = ProcessCpuMicros();
    const auto start = std::chrono::steady_clock::now();
    // The measured phase uses another random key sequence than the warmup.
    const auto end =
        RunPhase(flags_.duration_sec, /*record=*/true, flags_.seed + 1);
    // Read the CPU clocks before the slow PrintResult(). The merge of the job
    // results in RunPhase() is in the process CPU (cpu_us_per_lookup), but not
    // in the caller or read executor CPU, and not in `seconds`.
    const uint64_t process_cpu = ProcessCpuMicros() - process_cpu0;
    const uint64_t caller_cpu = SumCpuNanos(caller_clocks_) - caller_cpu0;
    const uint64_t e_cpu = SumCpuNanos(e_clocks_) - e_cpu0;
    const double seconds = std::chrono::duration<double>(end - start).count();
    PrintResult(seconds, process_cpu, caller_cpu, e_cpu);
    caller_executor_->join();
    return errors_.load() == 0 && warmup_errors == 0 ? 0 : 1;
  }

 private:
  bool Setup() {
    fs_ = std::make_shared<CountingFileSystem>(FileSystem::Default());
    env_ = NewCompositeEnv(fs_);
    statistics_ = CreateDBStatistics();

    BlockBasedTableOptions table_options;
    table_options.block_size = flags_.block_size;
    table_options.filter_policy.reset(NewBloomFilterPolicy(10));
    table_options.cache_index_and_filter_blocks = false;
    // 64 shards (6 bits) is what the default (-1) picks for a cache of 32 MB
    // or more. A fixed value keeps the shard count the same for every
    // --block_cache_mb.
    table_options.block_cache = NewLRUCache(
        static_cast<size_t>(flags_.block_cache_mb) << 20, /*num_shard_bits=*/6);
    options_.env = env_.get();
    options_.statistics = statistics_;
    options_.compression = kNoCompression;
    options_.table_factory.reset(NewBlockBasedTableFactory(table_options));
    options_.use_direct_reads = flags_.direct_io;
    options_.read_io_executor_threads = flags_.e_threads;

    // The name holds the flags that shape the SST (see "SST file" at the top
    // of this file), so --create=0 reuses only a file whose name has the same
    // values.
    const std::string sst = flags_.db_path + "/late_handoff_bench_" +
                            std::to_string(flags_.num_keys) + "_" +
                            std::to_string(flags_.value_size) + "_" +
                            std::to_string(flags_.block_size) + ".sst";
    if (flags_.create || !env_->FileExists(sst).ok()) {
      Status s = env_->CreateDirIfMissing(flags_.db_path);
      if (s.ok()) {
        s = WriteSst(sst);
      }
      if (!s.ok()) {
        fprintf(stderr, "create SST: %s\n", s.ToString().c_str());
        return false;
      }
    }
    reader_ = std::make_unique<SstFileReader>(options_);
    Status s = reader_->Open(sst);
    if (!s.ok()) {
      fprintf(stderr, "open SST: %s\n", s.ToString().c_str());
      return false;
    }
    // --create=0 reuses the file, so check that it has --num_keys entries. The
    // file name alone does not prove what the file holds.
    const auto props = reader_->GetTableProperties();
    if (props == nullptr ||
        props->num_entries != static_cast<uint64_t>(flags_.num_keys)) {
      fprintf(stderr,
              "the SST does not match --num_keys; rerun with --create=1\n");
      return false;
    }
    read_executor_ = fs_->GetReadExecutor();
    if (read_executor_ == nullptr) {
      fprintf(stderr, "the FileSystem has no read executor\n");
      return false;
    }
    caller_executor_ =
        std::make_unique<folly::IOThreadPoolExecutor>(flags_.callers);
    caller_clocks_ = ThreadClocks(caller_executor_.get(), flags_.callers,
                                  flags_.disable_perf_stats);
    e_clocks_ = ThreadClocks(read_executor_, flags_.e_threads,
                             flags_.disable_perf_stats);
    // Without a clock for every thread, the CPU columns would miss threads.
    if (caller_clocks_.size() != static_cast<size_t>(flags_.callers) ||
        e_clocks_.size() != static_cast<size_t>(flags_.e_threads)) {
      fprintf(stderr,
              "found the CPU clocks of %zu of %d caller threads and %zu of %d "
              "read executor threads\n",
              caller_clocks_.size(), flags_.callers, e_clocks_.size(),
              flags_.e_threads);
      return false;
    }

    hot_keys_ = std::min(flags_.hot_keys, flags_.num_keys);
    WarmHotSet();
    if (errors_.load() != 0) {
      return false;
    }
    if (flags_.workload == "fp_absent") {
      if (!FindFalsePositiveKeys()) {
        return false;
      }
      if (fp_keys_.empty()) {
        fprintf(stderr, "found no Bloom false positive keys\n");
        return false;
      }
    }
    return true;
  }

  Status WriteSst(const std::string& sst) {
    Options write_options = options_;
    write_options.use_direct_reads = false;
    SstFileWriter writer(EnvOptions(), write_options);
    Status s = writer.Open(sst);
    const std::string value(flags_.value_size, 'v');
    for (int64_t i = 0; s.ok() && i < flags_.num_keys; ++i) {
      s = writer.Put(KeyAt(2 * i), value);
    }
    if (s.ok()) {
      s = writer.Finish();
    }
    return s;
  }

  void WarmHotSet() {
    if (flags_.workload == "cold" || flags_.workload == "fp_absent") {
      return;
    }
    std::string value;
    for (int64_t i = 0; i < hot_keys_; ++i) {
      Status s = reader_->Get(ReadOptions(), KeyAt(2 * i), &value);
      if (!s.ok() && errors_.fetch_add(1) == 0) {
        fprintf(stderr, "warmup error: %s\n", s.ToString().c_str());
      }
    }
  }

  // Finds absent keys that pass the Bloom filter. A probe with
  // read_tier=kBlockCacheTier reads nothing; a Bloom rejection counts
  // BLOOM_FILTER_USEFUL, so a probe that does not count it passed the filter.
  // The search stops at 100000 keys to bound its time and memory. It probes
  // odd keys from the start of the file. About 0.95% of absent keys pass a
  // Bloom filter with 10 bits per key (an estimate: the expected false
  // positive rate at that setting, see include/rocksdb/filter_policy.h). So
  // above about 10.5M keys, the found keys come only from the start of the key
  // range. Returns false on a probe status other than NotFound or Incomplete.
  bool FindFalsePositiveKeys() {
    ReadOptions probe;
    probe.read_tier = kBlockCacheTier;
    std::string value;
    for (int64_t i = 0; i < flags_.num_keys && fp_keys_.size() < 100000; ++i) {
      const uint64_t useful = statistics_->getTickerCount(BLOOM_FILTER_USEFUL);
      // NotFound: the filter or the cached block says the key is absent.
      // Incomplete: the probe needed a block that is not in the block cache.
      const Status s = reader_->Get(probe, KeyAt(2 * i + 1), &value);
      if (!s.IsNotFound() && !s.IsIncomplete()) {
        fprintf(stderr, "false positive search error: %s\n",
                s.ToString().c_str());
        return false;
      }
      if (statistics_->getTickerCount(BLOOM_FILTER_USEFUL) == useful) {
        fp_keys_.push_back(2 * i + 1);
      }
    }
    return true;
  }

  // Picks the key number for one lookup of the workload.
  int64_t NextKey(Random64* rnd) const {
    const std::string& w = flags_.workload;
    const int64_t n = flags_.num_keys;
    if (w == "warm") {
      return 2 * static_cast<int64_t>(rnd->Uniform(hot_keys_));
    }
    if (w == "cold") {
      return 2 * static_cast<int64_t>(rnd->Uniform(n));
    }
    if (w == "fp_absent") {
      return fp_keys_[rnd->Uniform(fp_keys_.size())];
    }
    const uint64_t pct = rnd->Uniform(100);
    if (w == "bloom_neg") {
      return pct < 90 ? 2 * static_cast<int64_t>(rnd->Uniform(n)) + 1
                      : 2 * static_cast<int64_t>(rnd->Uniform(hot_keys_));
    }
    // mixed
    if (pct < 90) {
      return 2 * static_cast<int64_t>(rnd->Uniform(n)) + 1;
    }
    if (pct < 99 || hot_keys_ >= n) {
      return 2 * static_cast<int64_t>(rnd->Uniform(hot_keys_));
    }
    return 2 * (hot_keys_ + static_cast<int64_t>(rnd->Uniform(n - hot_keys_)));
  }

  // The control probe inside one coroutine frame, for the control_coframe
  // modes. Like CoroDB::CoGet(), it is a static function that returns a
  // folly::coro::Task<Status>. With `with_stats`, it also creates the
  // per-lookup stats scope that CoGet() creates. LookupOnce() stores the task
  // before awaiting it: folly::coro::Task is coro_await_elidable, so a clang
  // build would otherwise place this frame inside the caller's frame, while
  // CoGet()'s frames (in db/coro_db.cc) are heap-allocated. `key` is taken by
  // value, because a Slice made from the caller's std::string for a reference
  // parameter would die before the stored task runs.
  static folly::coro::Task<Status> ProbeInFrame(SstFileReader* reader,
                                                const ReadOptions& probe,
                                                Slice key, PinnableSlice* value,
                                                bool with_stats, Env* env) {
    if (with_stats) {
      CoroutineStatsContextScope stats_scope(
          CaptureAndDisableCoroutineStatsConfig(), env);
      co_return reader->Get(probe, key, value);
    }
    co_return reader->Get(probe, key, value);
  }

  // The results of one job. Each job keeps them in its own frame and moves
  // them out once at the end, so that counting writes no shared memory.
  struct JobResult {
    std::vector<uint64_t> latencies;
    std::vector<uint64_t> lateness;
    uint64_t lookups = 0;
    // Probes that returned Incomplete (control modes).
    uint64_t probe_incomplete = 0;
    // f2_sync_entry only: lookups that Get() finished.
    uint64_t f2_sync_done = 0;
    // f2_sync_entry only: awaited ReadPending() tasks.
    uint64_t f2_pending = 0;
  };

  // Runs one lookup in the selected mode. Every mode uses the PinnableSlice
  // overloads, as a server that consumes the value in place does, so no mode
  // pays for an extra std::string wrapper frame or copy that another skips.
  // `point_lookup` and `counts` belong to the job. Only f2_sync_entry uses
  // `point_lookup`.
  folly::coro::Task<Status> LookupOnce(const std::string& key,
                                       PinnableSlice* value,
                                       SstPointLookup* point_lookup,
                                       JobResult* counts) {
    const ReadOptions read_options;
    if (flags_.mode == "f2_sync_entry") {
      Status s;
      if (point_lookup->Get(read_options, key, value, &s)) {
        ++counts->f2_sync_done;
        co_return s;
      }
      ++counts->f2_pending;
      // Get() does not set `s` when it returns false.
      s.PermitUncheckedError();
      co_return co_await point_lookup->ReadPending();
    }
    if (flags_.mode == "control_coframe" ||
        flags_.mode == "control_coframe_stats") {
      ReadOptions probe = read_options;
      probe.read_tier = kBlockCacheTier;
      // Stored before the co_await, so that clang does not elide the frame
      // allocation (see ProbeInFrame()).
      folly::coro::Task<Status> probe_task =
          ProbeInFrame(reader_.get(), probe, key, value,
                       flags_.mode == "control_coframe_stats", options_.env);
      Status s = co_await std::move(probe_task);
      if (!s.IsIncomplete()) {
        co_return s;
      }
      ++counts->probe_incomplete;
    } else if (flags_.mode == "control") {
      // The probe of the control: a synchronous cache-only Get() on the
      // caller, then CoGet() when the answer may need a read.
      ReadOptions probe = read_options;
      probe.read_tier = kBlockCacheTier;
      Status s = reader_->Get(probe, key, value);
      if (!s.IsIncomplete()) {
        co_return s;
      }
      ++counts->probe_incomplete;
    }
    co_return co_await CoroDB::CoGet(reader_.get(), read_options, key, value);
  }

  // Returns `to - from` in nanoseconds, or 0 when `to` is earlier.
  static uint64_t NanosSince(std::chrono::steady_clock::time_point from,
                             std::chrono::steady_clock::time_point to) {
    const int64_t nanos =
        std::chrono::duration_cast<std::chrono::nanoseconds>(to - from).count();
    return nanos > 0 ? static_cast<uint64_t>(nanos) : 0;
  }

  // Suspends the job until steady_clock reaches `until`. The EventBase timer
  // has millisecond resolution, so the delay is rounded up, and the loop
  // checks the clock again after each wakeup.
  static folly::coro::Task<void> WaitUntil(
      folly::EventBase* evb, std::chrono::steady_clock::time_point until) {
    for (auto now = std::chrono::steady_clock::now(); now < until;
         now = std::chrono::steady_clock::now()) {
      const int64_t delay_ms =
          std::chrono::ceil<std::chrono::milliseconds>(until - now).count();
      folly::coro::Baton baton;
      evb->runAfterDelay([&baton] { baton.post(); },
                         static_cast<uint32_t>(std::max<int64_t>(1, delay_ms)));
      co_await baton;
    }
  }

  // One job: a loop of lookups on one caller EventBase. With --qps, each job
  // starts its lookups at fixed times. The latency of a lookup runs from its
  // actual start. The start lateness (actual start minus scheduled time) shows
  // whether the job keeps the schedule.
  folly::coro::Task<void> Job(folly::EventBase* evb, uint32_t seed,
                              std::chrono::steady_clock::time_point end,
                              std::chrono::nanoseconds interval, bool record,
                              JobResult* result_out) {
    Random64 rnd(seed);
    PinnableSlice value;
    // A job runs one lookup at a time, so one SstPointLookup per job is
    // enough. Only f2_sync_entry uses it.
    SstPointLookup point_lookup(reader_.get());
    JobResult result;
    // Every mode copies a found value out once, the same consume work.
    std::string consumed;
    auto next = std::chrono::steady_clock::now();
    while (true) {
      if (std::chrono::steady_clock::now() >= end) {
        break;
      }
      std::chrono::steady_clock::time_point scheduled{};
      if (interval.count() > 0) {
        scheduled = next;
        // Start no lookup at or after the deadline. A job whose next start is
        // at or past the deadline waits only until the deadline. WaitUntil()
        // can return after the deadline, so the clock is checked again after
        // the wait as well.
        if (scheduled >= end) {
          co_await WaitUntil(evb, end);
          break;
        }
        co_await WaitUntil(evb, scheduled);
        if (std::chrono::steady_clock::now() >= end) {
          break;
        }
        next += interval;
      }
      // The key is made before `start`, so the latency does not include it.
      const std::string key = KeyAt(NextKey(&rnd));
      const auto start = std::chrono::steady_clock::now();
      Status s = co_await LookupOnce(key, &value, &point_lookup, &result);
      if (s.ok()) {
        consumed.assign(value.data(), value.size());
      }
      value.Reset();
      if (!s.ok() && !s.IsNotFound()) {
        if (errors_.fetch_add(1) == 0) {
          fprintf(stderr, "lookup error: %s\n", s.ToString().c_str());
        }
      }
      if (record) {
        result.latencies.push_back(
            NanosSince(start, std::chrono::steady_clock::now()));
        if (interval.count() > 0) {
          result.lateness.push_back(NanosSince(scheduled, start));
        }
        ++result.lookups;
      }
    }
    *result_out = std::move(result);
  }

  // Runs the jobs for `seconds`. `seed_base` makes the keys of each phase
  // differ. Returns the steady_clock time when the last job ended, before the
  // results are merged.
  std::chrono::steady_clock::time_point RunPhase(double seconds, bool record,
                                                 uint32_t seed_base) {
    const int jobs = flags_.callers * flags_.concurrency;
    const auto end = std::chrono::steady_clock::now() +
                     std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::duration<double>(seconds));
    std::chrono::nanoseconds interval{0};
    if (flags_.qps > 0) {
      interval = std::chrono::nanoseconds(1000000000LL * jobs / flags_.qps);
    }
    std::vector<JobResult> results(jobs);
    std::vector<folly::SemiFuture<folly::Unit>> futures;
    std::vector<folly::EventBase*> caller_evbs;
    for (int c = 0; c < flags_.callers * 8 &&
                    static_cast<int>(caller_evbs.size()) < flags_.callers;
         ++c) {
      folly::EventBase* evb = caller_executor_->getEventBase();
      if (std::find(caller_evbs.begin(), caller_evbs.end(), evb) ==
          caller_evbs.end()) {
        caller_evbs.push_back(evb);
      }
    }
    // 1000003 is a prime. While the job count (--callers x --concurrency) is
    // below it, the job seeds of two phases (seed_base and seed_base + 1) do
    // not overlap.
    for (int j = 0; j < jobs; ++j) {
      folly::EventBase* evb = caller_evbs[j % caller_evbs.size()];
      futures.push_back(
          folly::coro::co_withExecutor(
              folly::getKeepAliveToken(evb),
              Job(evb, seed_base * 1000003U + static_cast<uint32_t>(j), end,
                  interval, record, &results[j]))
              .start());
    }
    for (auto& f : futures) {
      std::move(f).get();
    }
    const auto phase_end = std::chrono::steady_clock::now();
    if (record) {
      for (const JobResult& r : results) {
        all_latencies_.insert(all_latencies_.end(), r.latencies.begin(),
                              r.latencies.end());
        all_lateness_.insert(all_lateness_.end(), r.lateness.begin(),
                             r.lateness.end());
        total_.lookups += r.lookups;
        total_.probe_incomplete += r.probe_incomplete;
        total_.f2_sync_done += r.f2_sync_done;
        total_.f2_pending += r.f2_pending;
      }
    }
    return phase_end;
  }

  void PrintResult(double seconds, uint64_t process_cpu_us,
                   uint64_t caller_cpu_ns, uint64_t e_cpu_ns) {
    std::sort(all_latencies_.begin(), all_latencies_.end());
    std::sort(all_lateness_.begin(), all_lateness_.end());
    // Percentile of a sorted vector of nanoseconds, in microseconds.
    auto pct_of = [](const std::vector<uint64_t>& sorted, double p) -> double {
      if (sorted.empty()) {
        return 0;
      }
      size_t idx = static_cast<size_t>(p * (sorted.size() - 1));
      return sorted[idx] / 1000.0;
    };
    auto pct = [&](double p) { return pct_of(all_latencies_, p); };
    double lateness_mean_us = 0;
    if (!all_lateness_.empty()) {
      double sum = 0;
      for (uint64_t v : all_lateness_) {
        sum += static_cast<double>(v);
      }
      lateness_mean_us = sum / all_lateness_.size() / 1000.0;
    }
    const double n = static_cast<double>(std::max<uint64_t>(1, total_.lookups));
    auto t = [&](Tickers ticker) {
      return statistics_->getTickerCount(ticker);
    };
    // E dispatches are derived, because the benchmark cannot hook EventBase
    // queues: base dispatches every lookup, control dispatches every probe
    // that returned Incomplete, and f2_sync_entry dispatches every awaited
    // ReadPending() task, because the callers never run on E. One dispatch
    // can make two reads (see the file comment).
    uint64_t e_dispatch = 0;
    if (flags_.mode == "base") {
      e_dispatch = total_.lookups;
    } else if (flags_.mode == "f2_sync_entry") {
      e_dispatch = total_.f2_pending;
    } else {
      e_dispatch = total_.probe_incomplete;
    }
    printf(
        "mode=%s workload=%s callers=%d e_threads=%d concurrency=%d "
        "qps=%" PRId64 " direct_io=%d seconds=%.2f lookups=%" PRIu64
        " disable_perf_stats=%d ops_per_sec=%.0f p50_us=%.2f p99_us=%.2f"
        " start_lateness_mean_us=%.2f start_lateness_p99_us=%.2f"
        " cpu_us_per_lookup=%.3f caller_cpu_us_per_lookup=%.3f"
        " e_cpu_us_per_lookup=%.3f e_dispatch_derived=%" PRIu64
        " probe_incomplete=%" PRIu64 " async_reads=%" PRIu64
        " async_read_fallbacks=%" PRIu64 " sync_reads=%" PRIu64
        " ticker_submit_fallback=%" PRIu64 " data_miss=%" PRIu64
        " data_hit=%" PRIu64 " data_add=%" PRIu64 " bloom_useful=%" PRIu64
        " f2_sync_done=%" PRIu64 " f2_pending=%" PRIu64 " errors=%" PRIu64 "\n",
        flags_.mode.c_str(), flags_.workload.c_str(), flags_.callers,
        flags_.e_threads, flags_.concurrency, flags_.qps,
        flags_.direct_io ? 1 : 0, seconds, total_.lookups,
        flags_.disable_perf_stats ? 1 : 0, total_.lookups / seconds, pct(0.50),
        pct(0.99), lateness_mean_us, pct_of(all_lateness_, 0.99),
        process_cpu_us / n, caller_cpu_ns / 1000.0 / n, e_cpu_ns / 1000.0 / n,
        e_dispatch, total_.probe_incomplete, g_async_reads.load(),
        g_async_read_fallbacks.load(), g_sync_reads.load(),
        t(FILE_SUBMIT_ASYNC_READ_FALLBACK), t(BLOCK_CACHE_DATA_MISS),
        t(BLOCK_CACHE_DATA_HIT), t(BLOCK_CACHE_DATA_ADD),
        t(BLOOM_FILTER_USEFUL), total_.f2_sync_done, total_.f2_pending,
        errors_.load());
    fflush(stdout);
  }

  const Flags flags_;
  std::shared_ptr<FileSystem> fs_;
  std::unique_ptr<Env> env_;
  std::shared_ptr<Statistics> statistics_;
  Options options_;
  std::unique_ptr<SstFileReader> reader_;
  folly::IOExecutor* read_executor_ = nullptr;
  std::unique_ptr<folly::IOThreadPoolExecutor> caller_executor_;
  std::vector<clockid_t> caller_clocks_;
  std::vector<clockid_t> e_clocks_;
  int64_t hot_keys_ = 0;
  std::vector<int64_t> fp_keys_;
  // The sums of the job results of the measured phase.
  JobResult total_;
  std::atomic<uint64_t> errors_{0};
  std::vector<uint64_t> all_latencies_;
  // Start lateness of each lookup with --qps, in nanoseconds.
  std::vector<uint64_t> all_lateness_;
};

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::Flags flags;
  if (!ROCKSDB_NAMESPACE::ParseFlags(argc, argv, &flags)) {
    return 1;
  }
  if (flags.db_path.empty()) {
    // `make run_microbench` runs every microbench without arguments.
    printf(
        "usage: %s --db_path=<dir> "
        "[--mode=base|control|control_coframe|control_coframe_stats|"
        "f2_sync_entry] "
        "[--workload=warm|bloom_neg|cold|fp_absent|mixed] ...\n",
        argv[0]);
    return 0;
  }
  return ROCKSDB_NAMESPACE::Bench(flags).Run();
}

#else  // USE_COROUTINES

int main() {
  printf("sst_point_lookup_bench needs a build with USE_COROUTINES\n");
  return 0;
}

#endif  // USE_COROUTINES
