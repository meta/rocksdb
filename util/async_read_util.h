//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#if defined(USE_COROUTINES)
#include <coroutine>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "folly/Executor.h"
#include "folly/coro/Task.h"
#include "folly/executors/IOExecutor.h"
#include "folly/io/async/EventBase.h"
#include "folly/io/async/Request.h"
#include "folly/tracing/AsyncStack.h"
#include "rocksdb/rocksdb_namespace.h"
#include "util/coro_stats_util.h"

namespace ROCKSDB_NAMESPACE {

// The read EventBase whose read completion the calling thread is running, or
// nullptr. The default FileSystem sets it only while it runs a read's
// callback, so only such a callback resumes a coroutine waiting in
// SubmitMultiReadAsync directly instead of through its executor.
inline folly::EventBase*& CurrentThreadReadEventBase() {
  static thread_local folly::EventBase* event_base = nullptr;
  return event_base;
}

// Returns the EventBase of `read_executor` to run a coroutine read on, or
// nullptr without an executor: the calling thread's own EventBase when it is
// a thread of `read_executor`, otherwise the one getEventBase() picks. Each
// thread remembers its own EventBase, keyed by the executor pointer, so later
// calls skip getEventBase(), which takes the executor's lock. This relies on
// two FileSystem::GetReadExecutor() rules: each executor thread keeps running
// the same EventBase until it exits, and the executor outlives those threads.
inline folly::EventBase* PickReadEventBase(folly::IOExecutor* read_executor) {
  struct OwnEventBase {
    folly::IOExecutor* executor = nullptr;
    folly::EventBase* event_base = nullptr;
  };
  static thread_local OwnEventBase own;
  if (read_executor == nullptr) {
    return nullptr;
  }
  if (own.executor == read_executor) {
    return own.event_base;
  }
  folly::EventBase* event_base = read_executor->getEventBase();
  if (event_base != nullptr && event_base->inRunningEventBaseThread()) {
    own = {read_executor, event_base};
  }
  return event_base;
}

// Starts `task` on `event_base`, inline when the call runs in its loop.
inline void StartAsyncRead(folly::EventBase* event_base,
                           folly::coro::Task<void> task) {
  auto task_with_executor = folly::coro::co_withExecutor(
      folly::Executor::getKeepAliveToken(event_base), std::move(task));
  if (event_base->inRunningEventBaseThread()) {
    std::move(task_with_executor).startInlineUnsafe([](auto&&) {});
  } else {
    std::move(task_with_executor).start([](auto&&) {});
  }
}

// The executor of one CoroDB read awaited by a coroutine whose executor is not
// an EventBase of the read executor. It runs the read in steps on that
// coroutine's executor: the first on the awaiting thread, then each function
// added to it, such as the resumption after file reads that the read submits
// on `read_event_base` (see SubmitMultiReadAsync). Steps run one at a time, so
// the concurrent per-file reads of a MultiGet never run at once, and each
// step moves the read's stats to the thread that runs it. The file reads a
// step submits go to `read_event_base` together when the step ends.
//
// A step runs the read until it suspends or ends. The read's task has this
// object as its executor, so every resumption of the read arrives through
// add(). In order: RunFirstStep() runs the first step; within a step,
// DeferSubmit() queues file reads, which SubmitDeferred() submits when the
// step ends; add() queues a step and, unless one is running or posted, posts
// RunSteps() to the awaiting coroutine's executor; RunSteps() runs the queued
// steps; the step that ends the read calls Finish(), and the awaiting
// coroutine resumes after that step.
class CallerExecutorRead final : public folly::Executor {
 public:
  CallerExecutorRead(folly::Executor::KeepAlive<> executor,
                     folly::EventBase* read_event_base)
      : executor_(std::move(executor)), read_event_base_(read_event_base) {}

  // The read whose step the calling thread runs, or nullptr.
  static CallerExecutorRead*& Current() {
    static thread_local CallerExecutorRead* read = nullptr;
    return read;
  }

  folly::EventBase* read_event_base() const { return read_event_base_; }

  // Called in the first step, after the read installs its stats.
  void SetStats(CoroutineStatsContextScope* stats) { stats_ = stats; }

  // Runs `start`, which starts the read on this executor and calls Finish()
  // when the read ends, as the first step. Returns false if the read ended in
  // it. Otherwise the step that ends the read resumes `caller`, possibly
  // before this returns, so the caller must not use this object again.
  template <typename Start>
  bool RunFirstStep(std::coroutine_handle<> caller,
                    folly::AsyncStackFrame* caller_frame,
                    Start&& start) noexcept {
    // Nothing is added before the read starts, so no other thread uses
    // running_ yet.
    running_ = true;
    CallerExecutorRead*& current = Current();
    CallerExecutorRead* const outer = std::exchange(current, this);
    std::forward<Start>(start)();
    current = outer;
    if (finished_) {
      return false;
    }
    SubmitDeferred();
    // folly restored the caller's context when the read suspended.
    caller_ = {caller, caller_frame, folly::RequestContext::saveContext()};
    stats_->LeaveThread();
    bool post;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      post = !steps_.empty();
      running_ = post;
    }
    if (post) {
      Post();
    }
    return true;
  }

  void Finish() { finished_ = true; }

  // Runs `submit` on the read EventBase after the running step.
  void DeferSubmit(folly::Func submit) {
    deferred_submits_.push_back(std::move(submit));
  }

  // Runs `func` as a step after the running step, if any.
  void add(folly::Func func) override {
    bool post;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      steps_.push_back(std::move(func));
      post = !running_;
      running_ = true;
    }
    if (post) {
      Post();
    }
  }

 private:
  struct Caller {
    std::coroutine_handle<> coroutine;
    folly::AsyncStackFrame* async_frame = nullptr;
    std::shared_ptr<folly::RequestContext> context;
  };

  void SubmitDeferred() {
    if (deferred_submits_.size() == 1) {
      read_event_base_->runInEventBaseThread(
          std::move(deferred_submits_.front()));
    } else if (!deferred_submits_.empty()) {
      read_event_base_->runInEventBaseThread(
          [submits = std::move(deferred_submits_)]() mutable {
            for (folly::Func& submit : submits) {
              submit();
            }
          });
    }
    deferred_submits_.clear();
  }

  void Post() {
    // Keep the posting thread's request context out of the steps.
    folly::RequestContextScopeGuard null_context{
        std::shared_ptr<folly::RequestContext>{}};
    executor_->add([this] { RunSteps(); });
  }

  void RunSteps() {
    CallerExecutorRead*& current = Current();
    CallerExecutorRead* const outer = current;
    for (;;) {
      {
        folly::Func step;
        {
          std::lock_guard<std::mutex> lock(mutex_);
          if (steps_.empty()) {
            running_ = false;
            return;
          }
          step = std::move(steps_.front());
          steps_.erase(steps_.begin());
        }
        current = this;
        stats_->EnterThread();
        step();
        current = outer;
      }
      SubmitDeferred();
      if (finished_) {
        // Resuming the caller can destroy this object.
        Caller caller = std::move(caller_);
        folly::RequestContextScopeGuard context_guard(
            std::move(caller.context));
        folly::resumeCoroutineWithNewAsyncStackRoot(caller.coroutine,
                                                    *caller.async_frame);
        return;
      }
      stats_->LeaveThread();
    }
  }

  folly::Executor::KeepAlive<> executor_;
  folly::EventBase* const read_event_base_;
  CoroutineStatsContextScope* stats_ = nullptr;
  Caller caller_;
  bool finished_ = false;
  // Protects only steps_ and running_.
  std::mutex mutex_;
  // Vectors allocate nothing until the read waits for a file read.
  std::vector<folly::Func> steps_;
  // True while a step runs and while RunSteps() is posted but not yet running,
  // so add() posts RunSteps() only when it is false.
  bool running_ = false;
  // Used only by the thread running a step.
  std::vector<folly::Func> deferred_submits_;
};

}  // namespace ROCKSDB_NAMESPACE
#endif  // USE_COROUTINES
