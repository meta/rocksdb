//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#if defined(USE_COROUTINES)
#include <exception>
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

// The read executor whose EventBase the calling thread runs, and that
// EventBase, once PickReadEventBase() has found them. This relies on two
// FileSystem::GetReadExecutor() rules: each executor thread keeps running the
// same EventBase until it exits, and the executor outlives those threads.
struct OwnReadEventBase {
  folly::IOExecutor* executor = nullptr;
  folly::EventBase* event_base = nullptr;
};

inline OwnReadEventBase& CurrentThreadOwnReadEventBase() {
  static thread_local OwnReadEventBase own;
  return own;
}

// Returns a keep-alive token for the EventBase of `read_executor` to run a
// coroutine read on, or an empty token without one: the calling thread's own
// EventBase when it is a thread of `read_executor`, otherwise one the executor
// picks. A thread the executor stops runs the work added through the token
// before it destroys the EventBase. The token is empty when the executor has
// no threads, and on an executor thread outside its EventBase's loop.
inline folly::Executor::KeepAlive<folly::EventBase> PickReadEventBase(
    folly::IOExecutor* read_executor) {
  if (read_executor == nullptr) {
    return {};
  }
  OwnReadEventBase& own = CurrentThreadOwnReadEventBase();
  if (own.executor == read_executor) {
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
  try {
    event_base = pick(read_executor);
  } catch (const std::exception&) {
    return {};
  }
  if (event_base && event_base->inRunningEventBaseThread()) {
    own = {read_executor, event_base.get()};
  }
  return event_base;
}

// Starts `task` on `event_base`, inline when the call runs in its loop.
inline void StartAsyncRead(
    folly::Executor::KeepAlive<folly::EventBase> event_base,
    folly::coro::Task<void> task) {
  const bool in_loop = event_base->inRunningEventBaseThread();
  auto task_with_executor =
      folly::coro::co_withExecutor(std::move(event_base), std::move(task));
  if (in_loop) {
    std::move(task_with_executor).startInlineUnsafe([](auto&&) {});
  } else {
    std::move(task_with_executor).start([](auto&&) {});
  }
}

}  // namespace ROCKSDB_NAMESPACE
#endif  // USE_COROUTINES
