//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "rocksdb/listener.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

enum class LsmEditCallbackSafety : uint8_t {
  // Job/DB locks or unfinished installation make edits unsafe.
  kDisallow,
  // Installation has finished; edits may proceed if they need no flush and
  // do not depend on this callback's listener leases.
  kAfterIngestion,
};

// A lease reserves a listener for one edit through deferred callback delivery.
// Leases are process-wide: edits on different DBs sharing a listener serialize.
// A callback must not wait for a lease whose release needs that callback to
// finish. Nested edits can acquire free leases. Implemented in
// file/file_util.cc. Defers callbacks that may call back into the DB until
// installation locks are released. Each listener can be leased by one edit at a
// time, through queued callback delivery; admission acquires the requested
// leases before taking DB locks. Construct and destroy on the same thread.
// Workers carrying the captured context append to this scope's queue; unrelated
// I/O remains synchronous. Admission rejects leases whose release depends on
// this thread or its callbacks. Nested scopes and callbacks can acquire free
// leases, but cannot wait for another active scope to release a requested
// listener. Check the construction status before taking DB locks.
class ScopedDeferredFileIOListeners {
 public:
  struct State;
  using Context = std::shared_ptr<State>;
  using FileCallback = void (EventListener::*)(const FileOperationInfo&);

  // Bind captured edit context around joined workers or a MANIFEST batch
  // processed on behalf of another thread. This does not acquire a lease.
  class ScopedContext {
   public:
    explicit ScopedContext(Context context);
    ~ScopedContext();
    ScopedContext(const ScopedContext&) = delete;
    ScopedContext& operator=(const ScopedContext&) = delete;
    ScopedContext(ScopedContext&&) = delete;
    ScopedContext& operator=(ScopedContext&&) = delete;

   private:
    Context previous_;
  };
  static Context CaptureContext();
  static bool IsInFileIOCallback();

  ScopedDeferredFileIOListeners(
      bool defer, const std::vector<std::shared_ptr<EventListener>>& listeners,
      Status* status);
  ~ScopedDeferredFileIOListeners();

  ScopedDeferredFileIOListeners(const ScopedDeferredFileIOListeners&) = delete;
  ScopedDeferredFileIOListeners& operator=(
      const ScopedDeferredFileIOListeners&) = delete;
  ScopedDeferredFileIOListeners(ScopedDeferredFileIOListeners&&) = delete;
  ScopedDeferredFileIOListeners& operator=(ScopedDeferredFileIOListeners&&) =
      delete;

  static void Notify(
      const std::vector<std::shared_ptr<EventListener>>& listeners,
      FileCallback callback, const FileOperationInfo& info);
  static void NotifyError(
      const std::vector<std::shared_ptr<EventListener>>& listeners,
      const IOErrorInfo& info);

  static bool HasReentrantLeaseDependency(
      const std::vector<std::shared_ptr<EventListener>>& listeners);

 private:
  std::shared_ptr<State> state_;
};

// Tracks synchronous lifecycle callbacks for dependencies on active listener
// leases. Callback delivery remains synchronous and on the calling thread.
class ScopedEventListenerCallback {
 public:
  ScopedEventListenerCallback(const EventListener* listener,
                              LsmEditCallbackSafety safety);
  ~ScopedEventListenerCallback();
  ScopedEventListenerCallback(const ScopedEventListenerCallback&) = delete;
  ScopedEventListenerCallback& operator=(const ScopedEventListenerCallback&) =
      delete;
  ScopedEventListenerCallback(ScopedEventListenerCallback&&) = delete;
  ScopedEventListenerCallback& operator=(ScopedEventListenerCallback&&) =
      delete;

  const EventListener* listener() const { return listener_; }
  const ScopedEventListenerCallback* previous() const { return previous_; }
  static bool IsActive();
  static bool DisallowsLsmEdits();

 private:
  const EventListener* listener_;
  const ScopedEventListenerCallback* previous_;
  LsmEditCallbackSafety safety_;
  const ScopedDeferredFileIOListeners::State* previous_capture_boundary_;
};

}  // namespace ROCKSDB_NAMESPACE
