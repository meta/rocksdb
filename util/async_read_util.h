//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#if defined(USE_COROUTINES)
#include <cassert>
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
#include "util/defer.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

// A read executor whose EventBase the calling thread runs, and that EventBase,
// once PickReadEventBase() or StartAsyncRead() finds them. A read that
// completes on this thread resumes the waiting coroutine directly when its
// executor is this EventBase. This relies on two FileSystem::GetReadExecutor()
// rules: each executor thread keeps running the same EventBase until it exits,
// and the executor outlives those threads.
struct OwnReadEventBase {
  folly::IOExecutor* executor = nullptr;
  folly::EventBase* event_base = nullptr;
};

inline OwnReadEventBase& CurrentThreadOwnReadEventBase() {
  static thread_local OwnReadEventBase own;
  return own;
}

// Returns the EventBase of `read_executor` to run a coroutine read on, or
// nullptr without an executor: the calling thread's own EventBase when it is
// a thread of `read_executor`, otherwise the one getEventBase() picks. Once a
// thread finds its own EventBase, later calls skip getEventBase(), which takes
// the executor's lock.
inline folly::EventBase* PickReadEventBase(folly::IOExecutor* read_executor) {
  if (read_executor == nullptr) {
    return nullptr;
  }
  OwnReadEventBase& own = CurrentThreadOwnReadEventBase();
  if (own.executor == read_executor) {
    return own.event_base;
  }
  folly::EventBase* event_base = read_executor->getEventBase();
  if (event_base != nullptr && event_base->inRunningEventBaseThread()) {
    own = {read_executor, event_base};
  }
  return event_base;
}

// Starts `task` on `event_base` of `read_executor`, inline when the call runs
// in its loop. The thread running that loop records `event_base` as its own,
// so reads that complete there resume `task` directly.
inline void StartAsyncRead(folly::IOExecutor* read_executor,
                           folly::EventBase* event_base,
                           folly::coro::Task<void> task) {
  auto start = [read_executor, event_base,
                task_with_executor = folly::coro::co_withExecutor(
                    folly::Executor::getKeepAliveToken(event_base),
                    std::move(task))]() mutable {
    CurrentThreadOwnReadEventBase() = {read_executor, event_base};
    std::move(task_with_executor).startInlineUnsafe([](auto&&) {});
  };
  if (event_base->inRunningEventBaseThread()) {
    start();
  } else {
    event_base->runInEventBaseThread(std::move(start));
  }
}

// Runs a read awaited off the read executor on the awaiting coroutine's
// executor, so a read that needs no file I/O needs no thread handoff. Its file
// reads still go to a read EventBase, which the default FileSystem needs for
// io_uring.
//
// This executor has no threads of its own. RunRead() owns it for one read
// and runs the read in steps, one at a time, on the caller's executor. A
// step runs the read from its start or a resume until it next suspends or
// finishes. Each step after the first runs a continuation that add() queued,
// for example when a file read completes. RunRead() runs the continuations
// queued while it waited as one batch, on one worker. A MultiGet can have
// several file reads in flight, but their continuations must take turns
// updating shared state such as the mask of completed keys.
//
// A CoGet() from a CPU pool that misses the block cache once:
//
//   caller's executor                         read EventBase
//   -----------------                         --------------
//   step 1, worker W1: memtable, index and
//     filter lookups. The data block is not
//     cached, so SubmitMultiReadAsync, which
//     finds this read via Current(), defers
//     its file read.
//   end of step 1: RunStep() posts      -----> submit the file read
//     deferred_submits_
//   RunRead() awaits the baton                  ...
//                                               completion: OnReadDone()
//                                       <-----  calls add(), which queues
//                                               the continuation in steps_
//                                               and posts the baton
//   batch, worker W2: RunReadySteps()
//     resumes the read, which finishes
//   RunRead() returns the result
class CallerExecutorRead final : public folly::Executor {
 public:
  explicit CallerExecutorRead(folly::EventBase* read_event_base)
      : read_event_base_(read_event_base) {}

  // The read whose step the calling thread runs, or nullptr.
  static CallerExecutorRead*& Current() {
    static thread_local CallerExecutorRead* read = nullptr;
    return read;
  }

  folly::EventBase* read_event_base() const { return read_event_base_; }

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
    } else {
      // Only this read's own file reads defer, and the read cannot finish
      // while one of them waits to be submitted.
      assert(deferred_submits_.empty());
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

  folly::EventBase* const read_event_base_;
  bool finished_ = false;
  SpinMutex mutex_{};
  std::vector<folly::Func> steps_;
  folly::coro::Baton ready_;
  // Used only by the thread running a step.
  std::vector<folly::Func> deferred_submits_;
};

}  // namespace ROCKSDB_NAMESPACE
#endif  // USE_COROUTINES
