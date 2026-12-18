//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
#pragma once
#include "monitoring/perf_level_imp.h"
#include "monitoring/statistics_impl.h"
#include "rocksdb/system_clock.h"

namespace ROCKSDB_NAMESPACE {

class PerfStepTimer {
 public:
  explicit PerfStepTimer(
      uint64_t* metric, SystemClock* clock = nullptr, bool use_cpu_time = false,
      PerfLevel enable_level = PerfLevel::kEnableTimeExceptForMutex,
      Statistics* statistics = nullptr, uint32_t ticker_type = 0)
      : perf_counter_enabled_(perf_level >= enable_level),
        use_cpu_time_(use_cpu_time),
        ticker_type_(ticker_type),
        clock_((perf_counter_enabled_ || statistics != nullptr)
                   ? (clock ? clock : SystemClock::Default().get())
                   : nullptr),
        start_(0),
        metric_(metric),
        statistics_(statistics) {}

  // No copying allowed
  PerfStepTimer(const PerfStepTimer&) = delete;
  PerfStepTimer& operator=(const PerfStepTimer&) = delete;
  PerfStepTimer(PerfStepTimer&&) = delete;
  PerfStepTimer& operator=(PerfStepTimer&&) = delete;

  ~PerfStepTimer() { Stop(); }

  void Start() {
    if (perf_counter_enabled_ || statistics_ != nullptr) {
      start_ = time_now();
    }
  }

  void Measure() {
    if (start_) {
      uint64_t now = time_now();
      *metric_ += now - start_;
      start_ = now;
    }
  }

  void Stop() {
    if (start_) {
      const uint64_t now = time_now();
      const uint64_t duration = now - start_;
      if (perf_counter_enabled_) {
        *metric_ += duration;
      }

      if (statistics_ != nullptr) {
        // The perf metric is in nanoseconds, but timing tickers are in
        // microseconds. Count the microsecond boundaries crossed, like a
        // NowMicros() difference, so short waits are not always rounded
        // down to 0.
        RecordTick(statistics_, ticker_type_, now / 1000 - start_ / 1000);
      }
      start_ = 0;
    }
  }

 private:
  uint64_t time_now() {
    if (!use_cpu_time_) {
      return clock_->NowNanos();
    } else {
      return clock_->CPUNanos();
    }
  }

  const bool perf_counter_enabled_;
  const bool use_cpu_time_;
  uint32_t ticker_type_;
  SystemClock* const clock_;
  uint64_t start_;
  uint64_t* metric_;
  Statistics* statistics_;
};

// A wall-clock PerfStepTimer for a span that includes a coroutine suspension.
// The coroutine can resume on another thread, which then holds the request's
// stats, so the timer looks up its metric in the stopping thread's TLS.
class PerfStepTimerAcrossSuspension {
 public:
  explicit PerfStepTimerAcrossSuspension(uint64_t* (*metric)())
      : clock_(perf_level >= PerfLevel::kEnableTimeExceptForMutex
                   ? SystemClock::Default().get()
                   : nullptr),
        metric_(metric) {}

  PerfStepTimerAcrossSuspension(const PerfStepTimerAcrossSuspension&) = delete;
  PerfStepTimerAcrossSuspension& operator=(
      const PerfStepTimerAcrossSuspension&) = delete;
  PerfStepTimerAcrossSuspension(PerfStepTimerAcrossSuspension&&) = delete;
  PerfStepTimerAcrossSuspension& operator=(PerfStepTimerAcrossSuspension&&) =
      delete;

  ~PerfStepTimerAcrossSuspension() { Stop(); }

  void Start() {
    if (clock_ != nullptr) {
      start_ = clock_->NowNanos();
    }
  }

  void Stop() {
    if (start_ != 0) {
      *metric_() += clock_->NowNanos() - start_;
      start_ = 0;
    }
  }

 private:
  SystemClock* const clock_;
  uint64_t start_ = 0;
  uint64_t* (*const metric_)();
};

}  // namespace ROCKSDB_NAMESPACE
