//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
#include "file/file_util.h"

#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <mutex>
#include <optional>
#include <string>

#include "file/file_io_listener.h"
#include "file/random_access_file_reader.h"
#include "file/sequence_file_reader.h"
#include "file/sst_file_manager_impl.h"
#include "file/writable_file_writer.h"
#include "rocksdb/env.h"
#include "rocksdb/statistics.h"
#include "test_util/sync_point.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {

// Retention stays bounded even for very large imports or slow listeners.
constexpr size_t kDeferredFileIOPayloadLimit = 1024 * 1024;
constexpr size_t kDeferredFileIOCallbackLimit = 4096;

struct ScopedDeferredFileIOListeners::State {
  struct LostOperation {
    FileOperationType operation;
    size_t length;
    uint64_t offset;
  };
  explicit State(
      const std::vector<std::shared_ptr<EventListener>>& source_listeners)
      : listeners(source_listeners),
        failed_listeners(source_listeners.size()),
        storage_error(status_to_io_status(Status::MemoryLimit()),
                      FileOperationType::kRead, std::string(), 0, 0) {
    storage_error.io_status.PermitUncheckedError();
    std::pair<size_t, size_t> limits{kDeferredFileIOPayloadLimit,
                                     kDeferredFileIOCallbackLimit};
    TEST_SYNC_POINT_CALLBACK(
        "ScopedDeferredFileIOListeners::NotificationLimits", &limits);
    bytes_limit = limits.first;
    callbacks_limit = limits.second;
    callbacks.reserve(callbacks_limit);
  }

  std::vector<std::shared_ptr<EventListener>> listeners;
  std::vector<std::optional<LostOperation>> failed_listeners;
  std::mutex mutex;
  std::vector<std::function<void()>> callbacks;
  size_t queued_bytes = 0;
  size_t bytes_limit = 0;
  size_t callbacks_limit = 0;
  bool closed = false;
  bool notification_storage_failed = false;
  IOErrorInfo storage_error;
  std::shared_ptr<State> previous_owned_scope;
};

namespace {
class FileIOCallbackGuard;
struct CallbackContext {
  const FileIOCallbackGuard* io_callback = nullptr;
  std::shared_ptr<ScopedDeferredFileIOListeners::State> owned_scope;
  const ScopedEventListenerCallback* event_callback = nullptr;
  const ScopedDeferredFileIOListeners::State* capture_boundary = nullptr;
};

CallbackContext& CurrentCallbacks() {
  static thread_local CallbackContext context;
  return context;
}
struct FileIOListenerRegistry {
  // Only edit admission and lease release access this registry.
  std::mutex mutex;
  std::condition_variable cv;
  using ListenerScopes =
      UnorderedMap<const EventListener*,
                   std::shared_ptr<ScopedDeferredFileIOListeners::State>>;
  ListenerScopes leased;
};

FileIOListenerRegistry& IOListenerRegistry() {
  static FileIOListenerRegistry registry;
  return registry;
}

class FileIOCallbackGuard {
 public:
  explicit FileIOCallbackGuard(const std::shared_ptr<EventListener>& listener)
      : listener_ptr(listener.get()),
        previous(CurrentCallbacks().io_callback),
        previous_capture_boundary(CurrentCallbacks().capture_boundary) {
    for (const std::shared_ptr<ScopedDeferredFileIOListeners::State>* link =
             &CurrentCallbacks().owned_scope;
         *link; link = &(*link)->previous_owned_scope) {
      const auto& scope = *link;
      // Callback-triggered I/O cannot enter a scope predating that callback.
      // A nested edit's new scope and contexts bound on its workers can
      // capture.
      if (scope.get() == previous_capture_boundary) {
        break;
      }
      if (std::any_of(scope->listeners.begin(), scope->listeners.end(),
                      [&](const auto& candidate) {
                        return candidate.get() == listener_ptr;
                      })) {
        state = scope;
        break;
      }
    }
    CurrentCallbacks().io_callback = this;
    CurrentCallbacks().capture_boundary = CurrentCallbacks().owned_scope.get();
  }
  ~FileIOCallbackGuard() {
    assert(CurrentCallbacks().io_callback == this);
    CurrentCallbacks().io_callback = previous;
    CurrentCallbacks().capture_boundary = previous_capture_boundary;
  }
  FileIOCallbackGuard(const FileIOCallbackGuard&) = delete;
  FileIOCallbackGuard& operator=(const FileIOCallbackGuard&) = delete;
  FileIOCallbackGuard(FileIOCallbackGuard&&) = delete;
  FileIOCallbackGuard& operator=(FileIOCallbackGuard&&) = delete;

  const EventListener* listener_ptr;
  const FileIOCallbackGuard* previous;
  const ScopedDeferredFileIOListeners::State* previous_capture_boundary;
  std::shared_ptr<ScopedDeferredFileIOListeners::State> state;
};

bool HasReentrantLeaseDependencyLocked(
    const std::vector<std::shared_ptr<EventListener>>& listeners,
    const FileIOListenerRegistry& registry) {
  const bool nested = CurrentCallbacks().owned_scope ||
                      CurrentCallbacks().io_callback ||
                      CurrentCallbacks().event_callback;
  for (const auto& listener : listeners) {
    if (nested && registry.leased.count(listener.get()) != 0) {
      return true;
    }
    for (const FileIOCallbackGuard* callback = CurrentCallbacks().io_callback;
         callback != nullptr; callback = callback->previous) {
      if (listener.get() == callback->listener_ptr) {
        return true;
      }
    }
  }
  return false;
}

// FileOperationInfo borrows its path and timestamp; queued events own them.
// Status members here are diagnostic copies; the operation return is checked
// independently by its caller.
// Listeners may ignore diagnostic status fields, and allocation failure can
// discard a queued event, so these copies do not require another Status check.
struct OwnedFileOperationInfo {
  explicit OwnedFileOperationInfo(const FileOperationInfo& source)
      : path(source.path),
        start(source.start_ts, FileOperationInfo::SteadyTimePoint()),
        info(source.type, path, start, start.second + source.duration,
             source.status, source.temperature) {
    info.offset = 0;
    info.length = 0;
    if (source.type == FileOperationType::kRead ||
        source.type == FileOperationType::kWrite ||
        source.type == FileOperationType::kRangeSync) {
      info.offset = source.offset;
      info.length = source.length;
    }
    info.status.PermitUncheckedError();
  }
  OwnedFileOperationInfo(const OwnedFileOperationInfo&) = delete;
  OwnedFileOperationInfo& operator=(const OwnedFileOperationInfo&) = delete;
  OwnedFileOperationInfo(OwnedFileOperationInfo&&) = delete;
  OwnedFileOperationInfo& operator=(OwnedFileOperationInfo&&) = delete;
  ~OwnedFileOperationInfo() = default;

  std::string path;
  FileOperationInfo::StartTimePoint start;
  FileOperationInfo info;
};

struct OwnedIOErrorInfo {
  explicit OwnedIOErrorInfo(const IOErrorInfo& source)
      : info(IOStatus::OK(), source.operation, std::string(), source.length,
             source.offset) {
    info.io_status.PermitUncheckedOk();
    info.file_path = source.file_path;
    info.io_status = status_to_io_status(Status(source.io_status));
    info.io_status.PermitUncheckedError();
  }
  OwnedIOErrorInfo(const OwnedIOErrorInfo&) = delete;
  OwnedIOErrorInfo& operator=(const OwnedIOErrorInfo&) = delete;
  OwnedIOErrorInfo(OwnedIOErrorInfo&&) = delete;
  OwnedIOErrorInfo& operator=(OwnedIOErrorInfo&&) = delete;
  ~OwnedIOErrorInfo() = default;
  IOErrorInfo info;
};
}  // namespace

ScopedEventListenerCallback::ScopedEventListenerCallback(
    const EventListener* listener, LsmEditCallbackSafety safety)
    : listener_(listener),
      previous_(CurrentCallbacks().event_callback),
      safety_(safety),
      previous_capture_boundary_(CurrentCallbacks().capture_boundary) {
  assert(listener != nullptr);
  CurrentCallbacks().event_callback = this;
  CurrentCallbacks().capture_boundary = CurrentCallbacks().owned_scope.get();
}

ScopedEventListenerCallback::~ScopedEventListenerCallback() {
  assert(CurrentCallbacks().event_callback == this);
  CurrentCallbacks().event_callback = previous_;
  CurrentCallbacks().capture_boundary = previous_capture_boundary_;
}

bool ScopedEventListenerCallback::IsActive() {
  return CurrentCallbacks().event_callback != nullptr;
}

bool ScopedDeferredFileIOListeners::IsInFileIOCallback() {
  return CurrentCallbacks().io_callback != nullptr;
}

bool ScopedEventListenerCallback::DisallowsLsmEdits() {
  for (const ScopedEventListenerCallback* callback =
           CurrentCallbacks().event_callback;
       callback != nullptr; callback = callback->previous_) {
    if (callback->safety_ == LsmEditCallbackSafety::kDisallow) {
      return true;
    }
  }
  return false;
}

ScopedDeferredFileIOListeners::ScopedDeferredFileIOListeners(
    bool defer, const std::vector<std::shared_ptr<EventListener>>& listeners,
    Status* status) {
  assert(status != nullptr);
  *status = Status::OK();
  if (!defer || listeners.empty()) {
    return;
  }
  state_ = std::make_shared<State>(listeners);
  auto& registry = IOListenerRegistry();
  std::unique_lock<std::mutex> lock(registry.mutex);
  TEST_SYNC_POINT("ScopedDeferredFileIOListeners::BeforeWaitForScopes");
  bool reentrant_dependency = false;
  registry.cv.wait(lock, [&]() {
    if (HasReentrantLeaseDependencyLocked(listeners, registry)) {
      reentrant_dependency = true;
      return true;
    }
    return std::none_of(listeners.begin(), listeners.end(),
                        [&](const auto& listener) {
                          return registry.leased.count(listener.get()) != 0;
                        });
  });
  if (reentrant_dependency) {
    state_.reset();
    *status = Status::NotSupported(
        "LSM edit cannot acquire a listener lease needed by the current "
        "callback");
    return;
  }
  try {
    for (const auto& listener : listeners) {
#ifndef NDEBUG
      std::function<void()> before_register;
      TEST_SYNC_POINT_CALLBACK(
          "ScopedDeferredFileIOListeners::BeforeRegisterLease",
          &before_register);
      if (before_register) {
        before_register();
      }
#endif
      registry.leased[listener.get()] = state_;
    }
  } catch (...) {
    for (const auto& listener : listeners) {
      const FileIOListenerRegistry::ListenerScopes::iterator lease =
          registry.leased.find(listener.get());
      if (lease != registry.leased.end() && lease->second == state_) {
        registry.leased.erase(lease);
      }
    }
    registry.cv.notify_all();
    throw;
  }
  state_->previous_owned_scope = CurrentCallbacks().owned_scope;
  CurrentCallbacks().owned_scope = state_;
}

ScopedDeferredFileIOListeners::~ScopedDeferredFileIOListeners() {
  if (!state_) {
    return;
  }
  assert(CurrentCallbacks().owned_scope == state_);
  auto& registry = IOListenerRegistry();
  std::vector<std::function<void()>> callbacks;
  bool notification_storage_failed;
  {
    std::lock_guard<std::mutex> lock(state_->mutex);
    state_->closed = true;
    callbacks.swap(state_->callbacks);
    notification_storage_failed = state_->notification_storage_failed;
  }
  // Closing stops enqueueing, but retains the listener lease through delivery.
  for (const auto& callback : callbacks) {
    callback();
  }
  if (notification_storage_failed) {
    for (size_t i = 0; i < state_->listeners.size(); ++i) {
      if (!state_->failed_listeners[i]) {
        continue;
      }
      const auto& listener = state_->listeners[i];
      const auto& lost = *state_->failed_listeners[i];
      state_->storage_error.operation = lost.operation;
      state_->storage_error.length = lost.length;
      state_->storage_error.offset = lost.offset;
      const ScopedEventListenerCallback callback_scope(
          listener.get(), LsmEditCallbackSafety::kDisallow);
      FileIOCallbackGuard callback_guard(listener);
      listener->OnIOError(state_->storage_error);
    }
  }
  {
    std::lock_guard<std::mutex> lock(registry.mutex);
    for (const auto& listener : state_->listeners) {
      const FileIOListenerRegistry::ListenerScopes::iterator lease =
          registry.leased.find(listener.get());
      if (lease != registry.leased.end()) {
        assert(lease->second == state_);
        registry.leased.erase(lease);
      }
    }
    registry.cv.notify_all();
  }
  CurrentCallbacks().owned_scope = state_->previous_owned_scope;
}

ScopedDeferredFileIOListeners::Context
ScopedDeferredFileIOListeners::CaptureContext() {
  const auto& callbacks = CurrentCallbacks();
  if (callbacks.owned_scope.get() == callbacks.capture_boundary) {
    return nullptr;
  }
  return callbacks.owned_scope;
}

ScopedDeferredFileIOListeners::ScopedContext::ScopedContext(Context context)
    : previous_(CurrentCallbacks().owned_scope) {
  if (context) {
    CurrentCallbacks().owned_scope = std::move(context);
  }
}

ScopedDeferredFileIOListeners::ScopedContext::~ScopedContext() {
  CurrentCallbacks().owned_scope = std::move(previous_);
}

bool ScopedDeferredFileIOListeners::HasReentrantLeaseDependency(
    const std::vector<std::shared_ptr<EventListener>>& listeners) {
  if (listeners.empty() || (CurrentCallbacks().owned_scope == nullptr &&
                            CurrentCallbacks().io_callback == nullptr &&
                            CurrentCallbacks().event_callback == nullptr)) {
    return false;
  }
  auto& registry = IOListenerRegistry();
  std::lock_guard<std::mutex> lock(registry.mutex);
  return HasReentrantLeaseDependencyLocked(listeners, registry);
}

namespace {
// Charge 256 bytes for the owned event, its shared control block and callback
// storage, plus the copied path/message bytes. Vector storage is separately
// bounded at 4096 callbacks. Each edit queue admits at most 1 MiB of payload.
size_t NotificationBytes(const std::string& path, const char* message) {
  const size_t message_bytes = message ? std::strlen(message) + 1 : 0;
  if (path.size() > kDeferredFileIOPayloadLimit ||
      message_bytes > kDeferredFileIOPayloadLimit) {
    return kDeferredFileIOPayloadLimit + 1;
  }
  return 256 + 2 * path.size() + message_bytes;
}

size_t NotificationBytes(const FileOperationInfo& info) {
  return NotificationBytes(info.path, info.status.getState());
}

size_t NotificationBytes(const IOErrorInfo& info) {
  return NotificationBytes(info.file_path, info.io_status.getState());
}

void RecordNotificationStorageFailure(
    ScopedDeferredFileIOListeners::State& state, const EventListener* listener,
    FileOperationType operation, size_t length, uint64_t offset) {
  for (size_t i = 0; i < state.listeners.size(); ++i) {
    if (state.listeners[i].get() == listener) {
      if (!state.failed_listeners[i]) {
        state.failed_listeners[i].emplace(
            ScopedDeferredFileIOListeners::State::LostOperation{
                operation, length, offset});
      }
      break;
    }
  }
  state.notification_storage_failed = true;
}

void RecordNotificationStorageFailure(
    ScopedDeferredFileIOListeners::State& state, const EventListener* listener,
    const FileOperationInfo& info) {
  const bool has_span = info.type == FileOperationType::kRead ||
                        info.type == FileOperationType::kWrite ||
                        info.type == FileOperationType::kRangeSync;
  RecordNotificationStorageFailure(state, listener, info.type,
                                   has_span ? info.length : 0,
                                   has_span ? info.offset : 0);
}

void RecordNotificationStorageFailure(
    ScopedDeferredFileIOListeners::State& state, const EventListener* listener,
    const IOErrorInfo& info) {
  RecordNotificationStorageFailure(state, listener, info.operation, info.length,
                                   info.offset);
}

template <typename Info, typename Copy, typename Deliver>
void NotifyOrDefer(
    const std::vector<std::shared_ptr<EventListener>>& listeners,
    const Info& info, Copy copy, Deliver deliver,
    [[maybe_unused]] const char* before_owned_event_point,
    [[maybe_unused]] const char* before_callback_insertion_point) {
  if (listeners.empty()) {
    return;
  }
  for (const auto& listener : listeners) {
    FileIOCallbackGuard guard(listener);
    if (!guard.state) {
      deliver(listener, info);
      continue;
    }
    {
      std::lock_guard<std::mutex> lock(guard.state->mutex);
      if (!guard.state->closed) {
        const size_t bytes = NotificationBytes(info);
        if (guard.state->callbacks.size() >= guard.state->callbacks_limit ||
            bytes > guard.state->bytes_limit - guard.state->queued_bytes) {
          RecordNotificationStorageFailure(*guard.state, listener.get(), info);
          continue;
        }
#ifndef NDEBUG
        std::function<void()> before_owned_event;
        TEST_SYNC_POINT_CALLBACK(before_owned_event_point, &before_owned_event);
        std::function<void()> before_callback_insertion;
        TEST_SYNC_POINT_CALLBACK(before_callback_insertion_point,
                                 &before_callback_insertion);
#endif
        try {
#ifndef NDEBUG
          if (before_owned_event) {
            before_owned_event();
          }
#endif
          using OwnedEvent = decltype(copy(info));
          const OwnedEvent owned = copy(info);
#ifndef NDEBUG
          if (before_callback_insertion) {
            before_callback_insertion();
          }
#endif
          guard.state->callbacks.emplace_back([listener, deliver, owned]() {
            FileIOCallbackGuard callback_guard(listener);
            deliver(listener, owned->info);
          });
          guard.state->queued_bytes += bytes;
        } catch (const std::bad_alloc&) {
          RecordNotificationStorageFailure(*guard.state, listener.get(), info);
        }
        continue;
      }
    }
    deliver(listener, info);
  }
}
}  // namespace

void ScopedDeferredFileIOListeners::Notify(
    const std::vector<std::shared_ptr<EventListener>>& listeners,
    FileCallback callback, const FileOperationInfo& info) {
  NotifyOrDefer(
      listeners, info,
      [](const FileOperationInfo& source) {
        return std::make_shared<OwnedFileOperationInfo>(source);
      },
      [callback](const std::shared_ptr<EventListener>& listener,
                 const FileOperationInfo& event) {
        (listener.get()->*callback)(event);
      },
      "ScopedDeferredFileIOListeners::BeforeOwnedEvent",
      "ScopedDeferredFileIOListeners::BeforeCallbackInsertion");
}

void ScopedDeferredFileIOListeners::NotifyError(
    const std::vector<std::shared_ptr<EventListener>>& listeners,
    const IOErrorInfo& info) {
  NotifyOrDefer(
      listeners, info,
      [](const IOErrorInfo& source) {
        return std::make_shared<OwnedIOErrorInfo>(source);
      },
      [](const std::shared_ptr<EventListener>& listener,
         const IOErrorInfo& event) { listener->OnIOError(event); },
      "ScopedDeferredFileIOListeners::BeforeOwnedErrorEvent",
      "ScopedDeferredFileIOListeners::BeforeErrorCallbackInsertion");
}

// Utility function to copy a file up to a specified length
IOStatus CopyFile(FileSystem* fs, const std::string& source,
                  Temperature src_temp_hint,
                  std::unique_ptr<WritableFileWriter>& dest_writer,
                  uint64_t size, bool use_fsync,
                  const std::shared_ptr<IOTracer>& io_tracer,
                  uint64_t max_read_buffer_size,
                  const std::optional<IOOptions>& readIOOptions,
                  const std::optional<IOOptions>& writeIOOptions) {
  FileOptions soptions;
  IOStatus io_s;
  std::unique_ptr<SequentialFileReader> src_reader;
  const IOOptions opts;

  {
    soptions.temperature = src_temp_hint;
    std::unique_ptr<FSSequentialFile> srcfile;
    io_s = fs->NewSequentialFile(source, soptions, &srcfile, nullptr);
    if (!io_s.ok()) {
      return io_s;
    }

    if (size == 0) {
      // default argument means copy everything
      io_s =
          fs->GetFileSize(source, readIOOptions.value_or(opts), &size, nullptr);
      if (!io_s.ok()) {
        return io_s;
      }
    }
    src_reader.reset(
        new SequentialFileReader(std::move(srcfile), source, io_tracer));
  }

  const size_t read_buffer_size = std::max(
      static_cast<size_t>(4096), static_cast<size_t>(max_read_buffer_size));
  std::unique_ptr<char[]> buffer;
  buffer.reset(new char[read_buffer_size]);

  Env::IOPriority read_rate_limiter_priority = Env::IO_TOTAL;
  if (readIOOptions.has_value()) {
    read_rate_limiter_priority = readIOOptions.value().rate_limiter_priority;
  }
  Slice slice;
  while (size > 0) {
    size_t bytes_to_read = std::min(static_cast<size_t>(read_buffer_size),
                                    static_cast<size_t>(size));
    // TODO: rate limit copy file
    io_s = status_to_io_status(src_reader->Read(
        bytes_to_read, &slice, buffer.get(),
        read_rate_limiter_priority /* rate_limiter_priority */));
    if (!io_s.ok()) {
      return io_s;
    }
    if (slice.size() == 0) {
      return IOStatus::Corruption(
          "File smaller than expected for copy: " + source + " expecting " +
          std::to_string(size) + " more bytes after " +
          std::to_string(dest_writer->GetFileSize()));
    }

    io_s = dest_writer->Append(slice, writeIOOptions.value_or(opts));
    if (!io_s.ok()) {
      return io_s;
    }
    size -= slice.size();
  }
  return use_fsync ? dest_writer->Fsync(writeIOOptions.value_or(opts))
                   : dest_writer->Sync(writeIOOptions.value_or(opts));
}

IOStatus CopyFile(FileSystem* fs, const std::string& source,
                  Temperature src_temp_hint, const std::string& destination,
                  Temperature dst_temp, uint64_t size, bool use_fsync,
                  const std::shared_ptr<IOTracer>& io_tracer,
                  uint64_t max_read_buffer_size,
                  const std::optional<IOOptions>& readIOOptions,
                  const std::optional<IOOptions>& writeIOOptions) {
  FileOptions options;
  IOStatus io_s;
  std::unique_ptr<WritableFileWriter> dest_writer;

  {
    options.temperature = dst_temp;
    std::unique_ptr<FSWritableFile> destfile;
    io_s = fs->NewWritableFile(destination, options, &destfile, nullptr);
    if (!io_s.ok()) {
      return io_s;
    }

    // TODO: pass in Histograms if the destination file is sst or blob
    dest_writer.reset(
        new WritableFileWriter(std::move(destfile), destination, options));
  }

  return CopyFile(fs, source, src_temp_hint, dest_writer, size, use_fsync,
                  io_tracer, max_read_buffer_size, readIOOptions,
                  writeIOOptions);
}

// Utility function to create a file with the provided contents
IOStatus CreateFile(FileSystem* fs, const std::string& destination,
                    const std::string& contents, bool use_fsync) {
  const EnvOptions soptions;
  IOStatus io_s;
  std::unique_ptr<WritableFileWriter> dest_writer;
  const IOOptions opts;

  std::unique_ptr<FSWritableFile> destfile;
  io_s = fs->NewWritableFile(destination, soptions, &destfile, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  // TODO: pass in Histograms if the destination file is sst or blob
  dest_writer.reset(
      new WritableFileWriter(std::move(destfile), destination, soptions));
  io_s = dest_writer->Append(Slice(contents), opts);
  if (!io_s.ok()) {
    return io_s;
  }
  return use_fsync ? dest_writer->Fsync(opts) : dest_writer->Sync(opts);
}

Status DeleteDBFile(const ImmutableDBOptions* db_options,
                    const std::string& fname, const std::string& dir_to_sync,
                    const bool force_bg, const bool force_fg) {
  SstFileManagerImpl* sfm = static_cast_with_check<SstFileManagerImpl>(
      db_options->sst_file_manager.get());
  if (sfm && !force_fg) {
    return sfm->ScheduleFileDeletion(fname, dir_to_sync, force_bg);
  } else {
    return db_options->env->DeleteFile(fname);
  }
}

Status DeleteUnaccountedDBFile(const ImmutableDBOptions* db_options,
                               const std::string& fname,
                               const std::string& dir_to_sync,
                               const bool force_bg, const bool force_fg,
                               std::optional<int32_t> bucket) {
  SstFileManagerImpl* sfm = static_cast_with_check<SstFileManagerImpl>(
      db_options->sst_file_manager.get());
  if (sfm && !force_fg) {
    return sfm->ScheduleUnaccountedFileDeletion(fname, dir_to_sync, force_bg,
                                                bucket);
  } else {
    return db_options->env->DeleteFile(fname);
  }
}

Status DeleteExistingTrashDBFile(const ImmutableDBOptions* db_options,
                                 const std::string& fname,
                                 const std::string& dir_to_sync,
                                 const bool force_bg, const bool force_fg,
                                 std::optional<int32_t> bucket) {
  SstFileManagerImpl* sfm = static_cast_with_check<SstFileManagerImpl>(
      db_options->sst_file_manager.get());
  if (sfm && !force_fg) {
    return sfm->ScheduleExistingTrashFileDeletion(fname, dir_to_sync, force_bg,
                                                  bucket);
  } else {
    return db_options->env->DeleteFile(fname);
  }
}

// requested_checksum_func_name brings the function name of the checksum
// generator in checksum_factory. Empty string is permitted, in which case the
// name of the generator created by the factory is unchecked. When
// `requested_checksum_func_name` is non-empty, however, the created generator's
// name must match it, otherwise an `InvalidArgument` error is returned.
IOStatus GenerateOneFileChecksum(
    FileSystem* fs, const std::string& file_path,
    FileChecksumGenFactory* checksum_factory,
    const std::string& requested_checksum_func_name, std::string* file_checksum,
    std::string* file_checksum_func_name,
    size_t verify_checksums_readahead_size, bool /*allow_mmap_reads*/,
    std::shared_ptr<IOTracer>& io_tracer, RateLimiter* rate_limiter,
    const ReadOptions& read_options, Statistics* stats, SystemClock* clock,
    const FileOptions& file_options) {
  if (checksum_factory == nullptr) {
    return IOStatus::InvalidArgument("Checksum factory is invalid");
  }
  assert(file_checksum != nullptr);
  assert(file_checksum_func_name != nullptr);

  FileChecksumGenContext gen_context;
  gen_context.requested_checksum_func_name = requested_checksum_func_name;
  gen_context.file_name = file_path;
  std::unique_ptr<FileChecksumGenerator> checksum_generator =
      checksum_factory->CreateFileChecksumGenerator(gen_context);
  if (checksum_generator == nullptr) {
    std::string msg =
        "Cannot get the file checksum generator based on the requested "
        "checksum function name: " +
        requested_checksum_func_name +
        " from checksum factory: " + checksum_factory->Name();
    return IOStatus::InvalidArgument(msg);
  } else {
    // For backward compatibility and use in file ingestion clients where there
    // is no stored checksum function name, `requested_checksum_func_name` can
    // be empty. If we give the requested checksum function name, we expect it
    // is the same name of the checksum generator.
    if (!requested_checksum_func_name.empty() &&
        checksum_generator->Name() != requested_checksum_func_name) {
      std::string msg = "Expected file checksum generator named '" +
                        requested_checksum_func_name +
                        "', while the factory created one "
                        "named '" +
                        checksum_generator->Name() + "'";
      return IOStatus::InvalidArgument(msg);
    }
  }

  uint64_t size;
  IOStatus io_s;
  std::unique_ptr<RandomAccessFileReader> reader;
  {
    std::unique_ptr<FSRandomAccessFile> r_file;
    FileOptions fopts = file_options;
    if (fopts.file_checksum.empty()) {
      // No expected checksum is known -- this is a from-scratch computation.
      fopts.file_checksum_func_name = kNoFileChecksumFuncName;
    }
    io_s = fs->NewRandomAccessFile(file_path, fopts, &r_file, nullptr);
    if (!io_s.ok()) {
      return io_s;
    }
    io_s = fs->GetFileSize(file_path, IOOptions(), &size, nullptr);
    if (!io_s.ok()) {
      return io_s;
    }
    reader.reset(new RandomAccessFileReader(
        std::move(r_file), file_path, clock, io_tracer, stats,
        Histograms::SST_READ_MICROS, nullptr, rate_limiter));
  }

  // Found that 256 KB readahead size provides the best performance, based on
  // experiments, for auto readahead. Experiment data is in PR #3282.
  size_t default_max_read_ahead_size = 256 * 1024;
  size_t readahead_size = (verify_checksums_readahead_size != 0)
                              ? verify_checksums_readahead_size
                              : default_max_read_ahead_size;
  std::unique_ptr<char[]> buf;
  if (reader->use_direct_io()) {
    size_t alignment = reader->file()->GetRequiredBufferAlignment();
    readahead_size = (readahead_size + alignment - 1) & ~(alignment - 1);
  }
  buf.reset(new char[readahead_size]);

  Slice slice;
  uint64_t offset = 0;
  IOOptions opts;
  IODebugContext dbg;
  io_s = reader->PrepareIOOptions(read_options, opts, &dbg);
  if (!io_s.ok()) {
    return io_s;
  }
  while (size > 0) {
    size_t bytes_to_read =
        static_cast<size_t>(std::min(uint64_t{readahead_size}, size));
    io_s = reader->Read(offset, bytes_to_read, opts, &slice, buf.get(), &dbg);
    if (!io_s.ok()) {
      return IOStatus::Corruption("file read failed with error: " +
                                  io_s.ToString());
    }
    if (slice.size() == 0) {
      return IOStatus::Corruption(
          "File smaller than expected for checksum: " + file_path +
          " expecting " + std::to_string(size) + " more bytes after " +
          std::to_string(offset));
    }
    checksum_generator->Update(slice.data(), slice.size());
    size -= slice.size();
    offset += slice.size();

    TEST_SYNC_POINT("GenerateOneFileChecksum::Chunk:0");
  }
  checksum_generator->Finalize();
  *file_checksum = checksum_generator->GetChecksum();
  *file_checksum_func_name = checksum_generator->Name();
  return IOStatus::OK();
}

Status DestroyDir(Env* env, const std::string& dir) {
  Status s;
  if (env->FileExists(dir).IsNotFound()) {
    return s;
  }
  std::vector<std::string> files_in_dir;
  s = env->GetChildren(dir, &files_in_dir);
  if (s.ok()) {
    for (auto& file_in_dir : files_in_dir) {
      std::string path = dir;
      path.append("/").append(file_in_dir);
      bool is_dir = false;
      s = env->IsDirectory(path, &is_dir);
      if (s.ok()) {
        if (is_dir) {
          s = DestroyDir(env, path);
        } else {
          s = env->DeleteFile(path);
        }
      } else if (s.IsNotSupported()) {
        s = Status::OK();
      }
      if (!s.ok()) {
        // IsDirectory, etc. might not report NotFound
        if (s.IsNotFound() || env->FileExists(path).IsNotFound()) {
          // Allow files to be deleted externally
          s = Status::OK();
        } else {
          break;
        }
      }
    }
  }

  if (s.ok()) {
    s = env->DeleteDir(dir);
    // DeleteDir might or might not report NotFound
    if (!s.ok() && (s.IsNotFound() || env->FileExists(dir).IsNotFound())) {
      // Allow to be deleted externally
      s = Status::OK();
    }
  }
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
