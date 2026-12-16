//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#if defined(USE_COROUTINES)
#include <utility>

#include "folly/Executor.h"
#include "folly/coro/Task.h"
#include "folly/executors/IOExecutor.h"
#include "folly/io/async/EventBase.h"
#include "rocksdb/rocksdb_namespace.h"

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

}  // namespace ROCKSDB_NAMESPACE
#endif  // USE_COROUTINES
