//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#if defined(USE_COROUTINES)
#include <cassert>
#include <exception>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "folly/Executor.h"
#include "folly/coro/Baton.h"
#include "folly/coro/Task.h"
#include "folly/executors/IOExecutor.h"
#include "folly/io/async/EventBase.h"
#include "folly/io/async/Request.h"
#include "rocksdb/rocksdb_namespace.h"
#include "test_util/sync_point.h"
#include "util/defer.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

// The read executor that the calling thread last used through
// PickReadEventBase() or StartAsyncRead(), and the EventBase of that executor
// which the thread runs, or nullptr when it runs none. A read that completes on
// this thread resumes the waiting coroutine directly when its executor is this
// EventBase. This relies on two FileSystem::GetReadExecutor() rules: each
// executor thread keeps running the same EventBase until it exits, and the
// executor outlives those threads.
struct OwnReadEventBase {
  folly::IOExecutor* executor = nullptr;
  folly::EventBase* event_base = nullptr;
};

inline OwnReadEventBase& CurrentThreadOwnReadEventBase() {
  static thread_local OwnReadEventBase own;
  return own;
}

// Returns a keep-alive token for the EventBase of `read_executor` that a
// coroutine read runs or submits its file reads on, or an empty token without
// one: the calling thread's own EventBase when it is a thread of
// `read_executor`, otherwise one the executor picks. A thread the executor
// stops runs the work added through the token before it destroys the EventBase.
// The token is empty when the executor has no threads, and on an executor
// thread outside its EventBase's loop.
inline folly::Executor::KeepAlive<folly::EventBase> PickReadEventBase(
    folly::IOExecutor* read_executor) {
  if (read_executor == nullptr) {
    return {};
  }
  OwnReadEventBase& own = CurrentThreadOwnReadEventBase();
  if (own.executor == read_executor && own.event_base != nullptr) {
    // Outside the loop, a stopped thread is destroying its EventBase, which
    // would not wait for a token taken now.
    if (!own.event_base->inRunningEventBaseThread()) {
      return {};
    }
    return folly::getKeepAliveToken(own.event_base);
  }
  // getEventBaseKeepAlive() takes the token together with the pick, so the
  // EventBase cannot be destroyed in between. Public builds can pin a folly
  // without it, where the token is taken after getEventBase() returns.
  auto pick =
      [](auto* executor) -> folly::Executor::KeepAlive<folly::EventBase> {
    if constexpr (requires { executor->getEventBaseKeepAlive(); }) {
      return executor->getEventBaseKeepAlive();
    } else {
      return folly::getKeepAliveToken(executor->getEventBase());
    }
  };
  folly::Executor::KeepAlive<folly::EventBase> event_base;
  // folly::IOThreadPoolExecutor throws when it has no threads, for example
  // after the application sets its thread count to 0.
  try {
    event_base = pick(read_executor);
  } catch (const std::exception&) {
    return {};
  }
  if (event_base) {
    own = {read_executor,
           event_base->inRunningEventBaseThread() ? event_base.get() : nullptr};
  }
  return event_base;
}

// Starts `task` on `event_base` of `read_executor`, inline when the call runs
// in its loop. The thread running that loop records `event_base` as its own,
// so reads that complete there resume `task` directly.
inline void StartAsyncRead(
    folly::IOExecutor* read_executor,
    folly::Executor::KeepAlive<folly::EventBase> event_base,
    folly::coro::Task<void> task) {
  folly::EventBase* const event_base_ptr = event_base.get();
  auto start = [read_executor, event_base_ptr,
                task_with_executor = folly::coro::co_withExecutor(
                    std::move(event_base), std::move(task))]() mutable {
    CurrentThreadOwnReadEventBase() = {read_executor, event_base_ptr};
    std::move(task_with_executor).startInlineUnsafe([](auto&&) {});
  };
  if (event_base_ptr->inRunningEventBaseThread()) {
    start();
  } else {
    event_base_ptr->runInEventBaseThread(std::move(start));
  }
}

// This executor has no threads of its own. RunRead() owns it for one read
// and runs the read in steps, one at a time, on the caller's executor. A
// step runs the read from its start or a resume until it next suspends or
// finishes. Each step after the first runs a continuation that add() queued,
// for example when a file read completes. RunRead() runs the continuations
// queued while it waited as one batch, on one worker. A MultiGet can have
// several file reads in flight, but their continuations must take turns
// updating shared state such as the mask of completed keys.
//
// A block read from a CPU pool illustrates the two directions of work.
//   CPU worker -> read EventBase
//     SubmitMultiReadAsync finds this read via Current() and defers the
//     submission. RunStep() sends deferred_submits_ when the step ends.
//   Read EventBase -> CPU worker
//     OnReadDone() calls add() on the saved executor to put the file
//     reader's continuation in steps_. RunRead() calls RunReadySteps()
//     to resume the reader, possibly on another worker of the same pool.
// Pick a read EventBase on the first file read and keep it alive until the
// read finishes, even if the application shrinks the read executor.
class CallerExecutorRead final : public folly::Executor {
 public:
  explicit CallerExecutorRead(folly::IOExecutor* read_executor)
      : read_executor_(read_executor) {}

  // The read whose step the calling thread runs, or nullptr.
  static CallerExecutorRead*& Current() {
    static thread_local CallerExecutorRead* read = nullptr;
    return read;
  }

  // The EventBase that the read submits its file reads on, picked once, on the
  // first call, or nullptr when the read executor offers none. Called only in a
  // step.
  folly::EventBase* ReadEventBase() {
    if (!picked_) {
      picked_ = true;
      read_event_base_ = PickReadEventBase(read_executor_);
      TEST_SYNC_POINT_CALLBACK("CallerExecutorRead::ReadEventBase:Picked",
                               read_event_base_.get());
    }
    return read_event_base_.get();
  }

  bool finished() const { return finished_; }
  void Finish() { finished_ = true; }

  // The first step starts the child inline. Each later step resumes a
  // suspended coroutine. In both cases step() returns here as soon as that
  // work suspends or finishes, even if other file reads are still pending.
  template <typename Step>
  void RunStep(Step step) {
    {
      SaveAndRestore<CallerExecutorRead*> current(&Current(), this);
      step();
    }
    if (!finished_) {
      SubmitDeferred();
    }
  }

  // Submit all the file reads of one step together on the read EventBase.
  void DeferSubmit(folly::Func submit) {
    deferred_submits_.push_back(std::move(submit));
  }

  // Only the first producer of each batch posts. The consumer must observe
  // that post before taking the batch, even if the queue is already nonempty:
  // it could otherwise finish the read while the producer is about to post.
  void add(folly::Func step) override {
    bool notify;
    {
      std::lock_guard<SpinMutex> lock(mutex_);
      notify = steps_.empty();
      steps_.push_back(std::move(step));
    }
    if (notify) {
      // Keep the posting thread's request context out of the resumption.
      folly::RequestContextScopeGuard null_context{
          std::shared_ptr<folly::RequestContext>{}};
      ready_.post();
    }
  }

  folly::coro::Baton& batch_baton() { return ready_; }

  void RunReadySteps() {
    std::vector<folly::Func> batch;
    {
      std::lock_guard<SpinMutex> lock(mutex_);
      assert(ready_.ready() && !steps_.empty());
      // Empty the queue and reset the baton under the same lock. Otherwise
      // we could clear a producer's wakeup for the next batch.
      batch.swap(steps_);
      ready_.reset();
    }
    // A step can itself call add(), so run it unlocked. Any steps added
    // while this batch runs go into the next batch, even on the same thread.
    for (folly::Func& step : batch) {
      assert(!finished_);
      RunStep(std::move(step));
    }
  }

 private:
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

  folly::IOExecutor* const read_executor_;
  // Set by the first ReadEventBase() call. Used only in steps.
  folly::Executor::KeepAlive<folly::EventBase> read_event_base_;
  bool picked_ = false;
  bool finished_ = false;
  SpinMutex mutex_{};
  std::vector<folly::Func> steps_;
  folly::coro::Baton ready_;
  // Used only by the thread running a step.
  std::vector<folly::Func> deferred_submits_;
};

}  // namespace ROCKSDB_NAMESPACE
#endif  // USE_COROUTINES
