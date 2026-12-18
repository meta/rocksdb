//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include <algorithm>
#include <cinttypes>
#include <map>
#include <memory>
#include <set>

#include "db/blob/blob_file_partition_manager.h"
#include "db/blob/blob_garbage_meter.h"
#include "db/blog_wal_reader.h"
#include "db/blog_wal_writer.h"
#include "db/builder.h"
#include "db/db_impl/db_impl.h"
#include "db/error_handler.h"
#include "db/legacy_wal_writer.h"
#include "db/log_writer.h"
#include "db/periodic_task_scheduler.h"
#include "db/version_util.h"
#include "db/wal_reader.h"
#include "db/write_batch_internal.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "file/sst_file_manager_impl.h"
#include "file/writable_file_writer.h"
#include "logging/logging.h"
#include "monitoring/persistent_stats_history.h"
#include "monitoring/statistics_impl.h"
#include "monitoring/thread_status_util.h"
#include "options/options_helper.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/wal_filter.h"
#include "test_util/sync_point.h"
#include "util/cast_util.h"
#include "util/compression.h"
#include "util/rate_limiter_impl.h"
#include "util/string_util.h"
#include "util/udt_util.h"

namespace ROCKSDB_NAMESPACE {
namespace {
// Opens `fname` for random reads with `file_options`. If that fails, returns
// InvalidArgument with `direct_io_unsupported` when the open succeeds without
// direct reads, or with the error of the failed open otherwise.
Status VerifyFileOptionsSupported(FileSystem* fs, const std::string& fname,
                                  FileOptions file_options,
                                  const char* direct_io_unsupported) {
  std::unique_ptr<FSRandomAccessFile> file;
  IOStatus s = fs->NewRandomAccessFile(fname, file_options, &file, nullptr);
  if (s.ok()) {
    return Status::OK();
  }
  std::string error_str = s.ToString();
  // Check if unsupported Direct I/O is the root cause
  file_options.use_direct_reads = false;
  s = fs->NewRandomAccessFile(fname, file_options, &file, nullptr);
  if (s.ok()) {
    return Status::InvalidArgument(direct_io_unsupported);
  }
  return Status::InvalidArgument("Found options incompatible with filesystem",
                                 error_str.c_str());
}
}  // namespace

Options SanitizeOptions(const std::string& dbname, const Options& src,
                        bool read_only, Status* logger_creation_s) {
  auto db_options =
      SanitizeOptions(dbname, DBOptions(src), read_only, logger_creation_s);
  ImmutableDBOptions immutable_db_options(db_options);
  auto cf_options = SanitizeCfOptions(immutable_db_options, read_only,
                                      ColumnFamilyOptions(src));
  return Options(db_options, cf_options);
}

DBOptions SanitizeOptions(const std::string& dbname, const DBOptions& src,
                          bool read_only, Status* logger_creation_s) {
  DBOptions result(src);

  if (result.env == nullptr) {
    result.env = Env::Default();
  }

  // result.max_open_files means an "infinite" open files.
  if (result.max_open_files != -1) {
    int max_max_open_files = port::GetMaxOpenFiles();
    if (max_max_open_files == -1) {
      max_max_open_files = 0x400000;
    }
    ClipToRange(&result.max_open_files, 20, max_max_open_files);
    TEST_SYNC_POINT_CALLBACK("SanitizeOptions::AfterChangeMaxOpenFiles",
                             &result.max_open_files);
  }

  if (result.info_log == nullptr && !read_only) {
    Status s = CreateLoggerFromOptions(dbname, result, &result.info_log);
    if (!s.ok()) {
      // No place suitable for logging
      result.info_log = nullptr;
      if (logger_creation_s) {
        *logger_creation_s = s;
      }
    }
  }

  if (!result.write_buffer_manager) {
    result.write_buffer_manager =
        std::make_shared<WriteBufferManager>(result.db_write_buffer_size);
  }
  auto bg_job_limits = DBImpl::GetBGJobLimits(
      result.max_background_flushes, result.max_background_compactions,
      result.max_background_jobs, true /* parallelize_compactions */);
  result.env->IncBackgroundThreadsIfNeeded(bg_job_limits.max_compactions,
                                           Env::Priority::LOW);
  result.env->IncBackgroundThreadsIfNeeded(bg_job_limits.max_flushes,
                                           Env::Priority::HIGH);

  if (result.rate_limiter.get() != nullptr) {
    if (result.bytes_per_sync == 0) {
      result.bytes_per_sync = 1024 * 1024;
    }
  }

  if (result.delayed_write_rate == 0) {
    if (result.rate_limiter.get() != nullptr) {
      result.delayed_write_rate = result.rate_limiter->GetBytesPerSecond();
    }
    if (result.delayed_write_rate == 0) {
      result.delayed_write_rate = 16 * 1024 * 1024;
    }
  }

  if (result.WAL_ttl_seconds > 0 || result.WAL_size_limit_MB > 0) {
    result.recycle_log_file_num = false;
  }

  if (result.recycle_log_file_num && !result.use_blog_format_for_wals &&
      (result.wal_recovery_mode ==
           WALRecoveryMode::kTolerateCorruptedTailRecords ||
       result.wal_recovery_mode == WALRecoveryMode::kAbsoluteConsistency)) {
    // - kTolerateCorruptedTailRecords is inconsistent with recycle log file
    //   feature. WAL recycling expects recovery success upon encountering a
    //   corrupt record at the point where new data ends and recycled data
    //   remains at the tail. However, `kTolerateCorruptedTailRecords` must fail
    //   upon encountering any such corrupt record, as it cannot differentiate
    //   between this and a real corruption, which would cause committed updates
    //   to be truncated -- a violation of the recovery guarantee.
    // - kPointInTimeRecovery and kAbsoluteConsistency are incompatible with
    //   recycle log file feature temporarily due to a bug found introducing a
    //   hole in the recovered data
    //   (https://github.com/meta/rocksdb/pull/7252#issuecomment-673766236).
    //   Besides this bug, we believe the features are fundamentally compatible.
    // Blog-format WALs are exempt from the above: the per-incarnation escape
    // sequence lets the reader distinguish stale recycled tail data from real
    // corruption, so both modes stay compatible with recycling.
    result.recycle_log_file_num = 0;
  }

  if (result.async_wal_precreate && result.recycle_log_file_num != 0) {
    // Async WAL precreation reserves a future log number, while WAL recycling
    // chooses from old WAL files. Keep the recycling behavior and disable only
    // the async optimization.
    result.async_wal_precreate = false;
    ROCKS_LOG_WARN(result.info_log,
                   "async_wal_precreate is disabled since "
                   "recycle_log_file_num is non-zero");
  }

  if (result.db_paths.size() == 0) {
    result.db_paths.emplace_back(dbname, std::numeric_limits<uint64_t>::max());
  } else if (result.wal_dir.empty()) {
    // Use dbname as default
    result.wal_dir = dbname;
  }
  if (!result.wal_dir.empty()) {
    // If there is a wal_dir already set, check to see if the wal_dir is the
    // same as the dbname AND the same as the db_path[0] (which must exist from
    // a few lines ago). If the wal_dir matches both of these values, then clear
    // the wal_dir value, which will make wal_dir == dbname.  Most likely this
    // condition was the result of reading an old options file where we forced
    // wal_dir to be set (to dbname).
    auto npath = NormalizePath(dbname + "/");
    if (npath == NormalizePath(result.wal_dir + "/") &&
        npath == NormalizePath(result.db_paths[0].path + "/")) {
      result.wal_dir.clear();
    }
  }

  if (!result.wal_dir.empty() && result.wal_dir.back() == '/') {
    result.wal_dir = result.wal_dir.substr(0, result.wal_dir.size() - 1);
  }

  // Force flush on DB open if 2PC is enabled, since with 2PC we have no
  // guarantee that consecutive log files have consecutive sequence id, which
  // make recovery complicated.
  if (result.allow_2pc) {
    result.avoid_flush_during_recovery = false;
  }

  ImmutableDBOptions immutable_db_options(result);
  if (!read_only && !immutable_db_options.IsWalDirSameAsDBPath()) {
    DeleteScheduler::CleanupWALDirectory(result.env,
                                         immutable_db_options.GetWalDir())
        .PermitUncheckedError();
  }

  // Create a default SstFileManager for purposes of tracking compaction size
  // and facilitating recovery from out of space errors.
  if (result.sst_file_manager.get() == nullptr) {
    std::shared_ptr<SstFileManager> sst_file_manager(
        NewSstFileManager(result.env, result.info_log));
    result.sst_file_manager = sst_file_manager;
  }

  // Legacy WALs use streaming compression, which supports only ZSTD.
  // Blog-format WALs use per-record block compression instead and accept any
  // type the compression manager supports (validated when the WAL is created),
  // so they are exempt from the streaming-only override below.
  if (!result.use_blog_format_for_wals &&
      !StreamingCompressionTypeSupported(result.wal_compression)) {
    result.wal_compression = kNoCompression;
    ROCKS_LOG_WARN(result.info_log,
                   "wal_compression is disabled since only zstd is supported");
  }

  return result;
}

namespace {
Status ValidateOptionsByTable(
    const DBOptions& db_opts,
    const std::vector<ColumnFamilyDescriptor>& column_families) {
  Status s;
  for (auto& cf : column_families) {
    s = ValidateOptions(db_opts, cf.options);
    if (!s.ok()) {
      return s;
    }
  }
  return Status::OK();
}
}  // namespace

Status DBImpl::ValidateOptions(
    const DBOptions& db_options,
    const std::vector<ColumnFamilyDescriptor>& column_families) {
  Status s;
  for (auto& cfd : column_families) {
    s = ColumnFamilyData::ValidateOptions(db_options, cfd.options);
    if (!s.ok()) {
      return s;
    }
    if (cfd.name == kDefaultColumnFamilyName) {
      if (cfd.options.disallow_memtable_writes) {
        return Status::InvalidArgument(
            "Default column family cannot use disallow_memtable_writes=true");
      }
    }
  }
  if (db_options.best_efforts_blob_db_repair &&
      std::none_of(column_families.begin(), column_families.end(),
                   [](const ColumnFamilyDescriptor& cf) {
                     return cf.options.enable_blob_files;
                   })) {
    return Status::InvalidArgument(
        "best_efforts_blob_db_repair requires enable_blob_files on at least "
        "one column family");
  }
  s = ValidateOptions(db_options);
  return s;
}

Status DBImpl::ValidateOptions(const DBOptions& db_options) {
  if (db_options.blob_direct_write_v2) {
    if (!db_options.use_blog_format_for_wals) {
      return Status::NotSupported(
          "blob_direct_write_v2 requires use_blog_format_for_wals=true");
    }
    if (db_options.enable_pipelined_write) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support enable_pipelined_write");
    }
    if (db_options.unordered_write) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support unordered_write");
    }
    if (db_options.two_write_queues) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support two_write_queues");
    }
    if (db_options.manual_wal_flush) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support manual_wal_flush");
    }
    if (db_options.allow_2pc) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support allow_2pc");
    }
    if (db_options.WAL_ttl_seconds > 0 || db_options.WAL_size_limit_MB > 0) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support WAL archival "
          "(WAL_ttl_seconds or WAL_size_limit_MB)");
    }
    if (db_options.wal_filter != nullptr) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support wal_filter");
    }
    if (!db_options.paranoid_checks) {
      return Status::NotSupported(
          "blob_direct_write_v2 does not support paranoid_checks=false");
    }
  }

  if (db_options.blog_wal_streaming_compression &&
      !db_options.use_blog_format_for_wals) {
    return Status::NotSupported(
        "blog_wal_streaming_compression requires "
        "use_blog_format_for_wals=true");
  }

  if (db_options.blog_wal_streaming_compression &&
      db_options.wal_compression != kZSTD) {
    return Status::NotSupported(
        "blog_wal_streaming_compression requires wal_compression=kZSTD");
  }

  if (db_options.read_io_executor_threads < 0) {
    return Status::InvalidArgument(
        "read_io_executor_threads must not be negative");
  }

  if (db_options.db_paths.size() > 4) {
    return Status::NotSupported(
        "More than four DB paths are not supported yet. ");
  }

  if (db_options.allow_mmap_reads && db_options.use_direct_reads) {
    // Protect against assert in PosixMMapReadableFile constructor
    return Status::NotSupported(
        "If memory mapped reads (allow_mmap_reads) are enabled "
        "then direct I/O reads (use_direct_reads) must be disabled. ");
  }

  if (db_options.allow_mmap_reads &&
      db_options.use_direct_io_for_compaction_reads) {
    // mmap reads and direct I/O share the same EnvOptions field, so enabling
    // both would try to mmap and O_DIRECT the same reads. Reject it here rather
    // than tripping a lower-level assert.
    return Status::NotSupported(
        "If memory mapped reads (allow_mmap_reads) are enabled "
        "then compaction-only direct I/O reads "
        "(use_direct_io_for_compaction_reads) must be disabled. ");
  }

  if (db_options.allow_mmap_writes &&
      db_options.use_direct_io_for_flush_and_compaction) {
    return Status::NotSupported(
        "If memory mapped writes (allow_mmap_writes) are enabled "
        "then direct I/O writes (use_direct_io_for_flush_and_compaction) must "
        "be disabled. ");
  }

  if (db_options.keep_log_file_num == 0) {
    return Status::InvalidArgument("keep_log_file_num must be greater than 0");
  }

  if (db_options.unordered_write &&
      !db_options.allow_concurrent_memtable_write) {
    return Status::InvalidArgument(
        "unordered_write is incompatible with "
        "!allow_concurrent_memtable_write");
  }

  if (db_options.unordered_write && db_options.enable_pipelined_write) {
    return Status::InvalidArgument(
        "unordered_write is incompatible with enable_pipelined_write");
  }

  if (db_options.atomic_flush && db_options.enable_pipelined_write) {
    return Status::InvalidArgument(
        "atomic_flush is incompatible with enable_pipelined_write");
  }

  if (db_options.two_write_queues && db_options.enable_pipelined_write) {
    return Status::InvalidArgument(
        "two_write_queues is incompatible with enable_pipelined_write");
  }

  if (db_options.use_direct_io_for_flush_and_compaction &&
      0 == db_options.writable_file_max_buffer_size) {
    return Status::InvalidArgument(
        "writes in direct IO require writable_file_max_buffer_size > 0");
  }

  if (db_options.daily_offpeak_time_utc != "") {
    int start_time;
    int end_time;
    if (!TryParseTimeRangeString(db_options.daily_offpeak_time_utc, start_time,
                                 end_time)) {
      return Status::InvalidArgument(
          "daily_offpeak_time_utc should be set in the format HH:mm-HH:mm "
          "(e.g. 04:30-07:30)");
    } else if (start_time == end_time) {
      return Status::InvalidArgument(
          "start_time and end_time cannot be the same");
    }
  }

  if (!db_options.write_dbid_to_manifest && !db_options.write_identity_file) {
    return Status::InvalidArgument(
        "write_dbid_to_manifest and write_identity_file cannot both be false");
  }
  return Status::OK();
}

Status DBImpl::NewDB(std::vector<std::string>* new_filenames) {
  VersionEdit new_db_edit;
  const WriteOptions write_options(Env::IOActivity::kDBOpen);
  Status s = SetupDBId(write_options, /*read_only=*/false, /*is_new_db=*/true,
                       /*is_retry=*/false, &new_db_edit);
  if (!s.ok()) {
    return s;
  }
  new_db_edit.SetLogNumber(0);
  new_db_edit.SetNextFile(2);
  new_db_edit.SetLastSequence(0);

  ROCKS_LOG_INFO(immutable_db_options_.info_log, "Creating manifest 1 \n");
  const std::string manifest = DescriptorFileName(dbname_, 1);
  IOOptions manifest_io_opts;
  manifest_io_opts.type = IOType::kManifest;
  {
    if (fs_->FileExists(manifest, manifest_io_opts, nullptr).ok()) {
      fs_->DeleteFile(manifest, manifest_io_opts, nullptr)
          .PermitUncheckedError();
    }
    std::unique_ptr<FSWritableFile> file;
    FileOptions file_options = fs_->OptimizeForManifestWrite(file_options_);
    // DB option takes precedence when not kUnknown
    if (immutable_db_options_.metadata_write_temperature !=
        Temperature::kUnknown) {
      file_options.temperature =
          immutable_db_options_.metadata_write_temperature;
    }
    file_options.io_options.type = IOType::kManifest;
    s = NewWritableFile(fs_.get(), manifest, &file, file_options);
    if (!s.ok()) {
      return s;
    }
    FileTypeSet tmp_set = immutable_db_options_.checksum_handoff_file_types;
    file->SetPreallocationBlockSize(
        mutable_db_options_.manifest_preallocation_size);
    std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
        std::move(file), manifest, file_options, immutable_db_options_.clock,
        io_tracer_, nullptr /* stats */,
        Histograms::HISTOGRAM_ENUM_MAX /* hist_type */,
        immutable_db_options_.listeners, nullptr,
        tmp_set.Contains(FileType::kDescriptorFile),
        tmp_set.Contains(FileType::kDescriptorFile)));
    log::Writer log(std::move(file_writer), 0, false);
    std::string record;
    new_db_edit.EncodeTo(&record);
    s = log.AddRecord(write_options, record);
    if (s.ok()) {
      s = SyncManifest(&immutable_db_options_, write_options, log.file());
    }
  }
  if (s.ok()) {
    // Make "CURRENT" file that points to the new manifest file.
    s = SetCurrentFile(write_options, fs_.get(), dbname_, 1,
                       immutable_db_options_.metadata_write_temperature,
                       directories_.GetDbDir());
    if (new_filenames) {
      new_filenames->emplace_back(
          manifest.substr(manifest.find_last_of("/\\") + 1));
    }
  } else {
    fs_->DeleteFile(manifest, manifest_io_opts, nullptr).PermitUncheckedError();
  }
  return s;
}

IOStatus DBImpl::CreateAndNewDirectory(
    FileSystem* fs, const std::string& dirname,
    std::unique_ptr<FSDirectory>* directory) {
  // We call CreateDirIfMissing() as the directory may already exist (if we
  // are reopening a DB), when this happens we don't want creating the
  // directory to cause an error. However, we need to check if creating the
  // directory fails or else we may get an obscure message about the lock
  // file not existing. One real-world example of this occurring is if
  // env->CreateDirIfMissing() doesn't create intermediate directories, e.g.
  // when dbname_ is "dir/db" but when "dir" doesn't exist.
  IOStatus io_s = fs->CreateDirIfMissing(dirname, IOOptions(), nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  return fs->NewDirectory(dirname, IOOptions(), directory, nullptr);
}

IOStatus Directories::SetDirectories(FileSystem* fs, const std::string& dbname,
                                     const std::string& wal_dir,
                                     const std::vector<DbPath>& data_paths) {
  IOStatus io_s = DBImpl::CreateAndNewDirectory(fs, dbname, &db_dir_);
  if (!io_s.ok()) {
    return io_s;
  }
  if (!wal_dir.empty() && dbname != wal_dir) {
    io_s = DBImpl::CreateAndNewDirectory(fs, wal_dir, &wal_dir_);
    if (!io_s.ok()) {
      return io_s;
    }
  }

  data_dirs_.clear();
  for (auto& p : data_paths) {
    const std::string db_path = p.path;
    if (db_path == dbname) {
      data_dirs_.emplace_back(nullptr);
    } else {
      std::unique_ptr<FSDirectory> path_directory;
      io_s = DBImpl::CreateAndNewDirectory(fs, db_path, &path_directory);
      if (!io_s.ok()) {
        return io_s;
      }
      data_dirs_.emplace_back(path_directory.release());
    }
  }
  assert(data_dirs_.size() == data_paths.size());
  return IOStatus::OK();
}

Status DBImpl::WalFileHasData(uint64_t wal_number, const std::string& fname,
                              bool* has_data) {
  assert(has_data != nullptr);
  uint64_t bytes = 0;
  Status s = env_->GetFileSize(fname, &bytes);
  if (!s.ok()) {
    return s;
  }
  if (bytes == 0) {
    *has_data = false;
    return s;
  }
  const FileOptions log_file_options = fs_->OptimizeForLogRead(file_options_);
  bool is_blog = false;
  const Status format_probe = IsBlogFormatWalFile(
      immutable_db_options_.fs, fname, log_file_options, &is_blog);
  // Empty only with proof: as for any byte of a legacy WAL, a failed probe
  // means data. A blog WAL is never zero bytes: a header, and footer records
  // after a clean close.
  *has_data = !format_probe.ok() || !is_blog ||
              !IsEmptyBlogFormatWalFile(immutable_db_options_.fs, fname,
                                        log_file_options, wal_number);
  return s;
}

Status DBImpl::Recover(
    const std::vector<ColumnFamilyDescriptor>& column_families, bool read_only,
    bool error_if_wal_file_exists, bool error_if_data_exists_in_wals,
    bool is_retry, uint64_t* recovered_seq, RecoveryContext* recovery_ctx,
    bool* can_retry) {
  mutex_.AssertHeld();

  const WriteOptions write_options(Env::IOActivity::kDBOpen);
  bool tmp_is_new_db = false;
  bool& is_new_db = recovery_ctx ? recovery_ctx->is_new_db_ : tmp_is_new_db;
  assert(db_lock_ == nullptr);
  std::vector<std::string> files_in_dbname;
  if (!read_only) {
    Status s = directories_.SetDirectories(fs_.get(), dbname_,
                                           immutable_db_options_.wal_dir,
                                           immutable_db_options_.db_paths);
    if (!s.ok()) {
      return s;
    }

    s = env_->LockFile(LockFileName(dbname_), &db_lock_);
    if (!s.ok()) {
      return s;
    }

    std::string current_fname = CurrentFileName(dbname_);
    // Path to any MANIFEST file in the db dir. It does not matter which one.
    // Since best-efforts recovery ignores CURRENT file, existence of a
    // MANIFEST indicates the recovery to recover existing db. If no MANIFEST
    // can be found, a new db will be created.
    std::string manifest_path;
    if (!immutable_db_options_.UsesBestEffortsRecoveryPath()) {
      s = env_->FileExists(current_fname);
    } else {
      s = Status::NotFound();
      IOOptions io_opts;
      io_opts.do_not_recurse = true;
      Status io_s = immutable_db_options_.fs->GetChildren(
          dbname_, io_opts, &files_in_dbname, /*IODebugContext*=*/nullptr);
      if (!io_s.ok()) {
        s = io_s;
        files_in_dbname.clear();
      }
      for (const std::string& file : files_in_dbname) {
        uint64_t number = 0;
        FileType type = kWalFile;  // initialize
        if (ParseFileName(file, &number, &type) && type == kDescriptorFile) {
          uint64_t bytes;
          s = env_->GetFileSize(DescriptorFileName(dbname_, number), &bytes);
          if (s.ok() && bytes != 0) {
            // Found non-empty MANIFEST (descriptor log), thus best-efforts
            // recovery does not have to treat the db as empty.
            manifest_path = dbname_ + "/" + file;
            break;
          }
        }
      }
    }
    if (s.IsNotFound()) {
      if (immutable_db_options_.create_if_missing) {
        s = NewDB(&files_in_dbname);
        is_new_db = true;
        if (!s.ok()) {
          return s;
        }
      } else {
        return Status::InvalidArgument(
            current_fname, "does not exist (create_if_missing is false)");
      }
    } else if (s.ok()) {
      if (immutable_db_options_.error_if_exists) {
        return Status::InvalidArgument(dbname_,
                                       "exists (error_if_exists is true)");
      }
    } else {
      // Unexpected error reading file
      assert(s.IsIOError());
      return s;
    }
    // Verify compatibility of file_options_ and filesystem
    {
      FileOptions customized_fs(file_options_);
      customized_fs.use_direct_reads |=
          immutable_db_options_.use_direct_io_for_flush_and_compaction ||
          immutable_db_options_.use_direct_io_for_compaction_reads;
      const std::string& fname =
          manifest_path.empty() ? current_fname : manifest_path;
      // This probe opens CURRENT, or under best-efforts recovery the MANIFEST
      // in manifest_path; tag the open with the type of the file it opens.
      customized_fs.io_options.type =
          manifest_path.empty() ? IOType::kMetadata : IOType::kManifest;
      s = VerifyFileOptionsSupported(
          fs_.get(), fname, customized_fs,
          "Direct I/O is not supported by the specified DB.");
      if (!s.ok()) {
        return s;
      }
    }
  } else if (immutable_db_options_.UsesBestEffortsRecoveryPath()) {
    assert(files_in_dbname.empty());
    IOOptions io_opts;
    io_opts.do_not_recurse = true;
    Status s = immutable_db_options_.fs->GetChildren(
        dbname_, io_opts, &files_in_dbname, /*IODebugContext*=*/nullptr);
    if (s.IsNotFound()) {
      return Status::InvalidArgument(dbname_,
                                     "does not exist (open for read only)");
    } else if (s.IsIOError()) {
      return s;
    }
    assert(s.ok());
  }
  assert(is_new_db || db_id_.empty());
  Status s;
  bool missing_table_file = false;
  if (!immutable_db_options_.UsesBestEffortsRecoveryPath()) {
    // Status of reading the descriptor file
    Status desc_status;
    s = versions_->Recover(column_families, read_only, &db_id_,
                           /*no_error_if_files_missing=*/false, is_retry,
                           &desc_status);
    desc_status.PermitUncheckedError();
    if (is_retry) {
      RecordTick(stats_, FILE_READ_CORRUPTION_RETRY_COUNT);
      if (desc_status.ok()) {
        RecordTick(stats_, FILE_READ_CORRUPTION_RETRY_SUCCESS_COUNT);
      }
    }
    if (can_retry) {
      // If we're opening for the first time and the failure is likely due to
      // a corrupt MANIFEST file (could result in either the log::Reader
      // detecting a corrupt record, or SST files not found error due to
      // discarding badly formed tail records)
      if (!is_retry &&
          (desc_status.IsCorruption() || s.IsNotFound() || s.IsCorruption()) &&
          CheckFSFeatureSupport(fs_.get(),
                                FSSupportedOps::kVerifyAndReconstructRead)) {
        *can_retry = true;
        ROCKS_LOG_ERROR(
            immutable_db_options_.info_log,
            "Possible corruption detected while replaying MANIFEST %s, %s. "
            "Will be retried.",
            desc_status.ToString().c_str(), s.ToString().c_str());
      } else {
        *can_retry = false;
      }
    }
  } else {
    assert(!files_in_dbname.empty());
    s = versions_->TryRecover(column_families, read_only, files_in_dbname,
                              &db_id_, &missing_table_file);
    if (s.ok()) {
      // TryRecover may delete previous column_family_set_.
      column_family_memtables_.reset(
          new ColumnFamilyMemTablesImpl(versions_->GetColumnFamilySet()));
    }
  }
  if (!s.ok()) {
    return s;
  }

  {
    // blog WAL files promoted before this open were registered from the
    // MANIFEST.
    s = blog_file_registry_.FinishManifestRecovery(
        versions_->current_blog_wal_blob_files());
    if (!s.ok()) {
      return s;
    }
    // Whatever the options say, so that blob indexes into blog WAL files
    // resolve, including during recovery flushes (merges and compaction
    // filters read blob values).
    for (ColumnFamilyData* cfd : *versions_->GetColumnFamilySet()) {
      cfd->SetBlogFileRegistry(&blog_file_registry_);
    }
    s = RollForwardBlogWalRenames(read_only);
    if (!s.ok()) {
      return s;
    }
  }

  if (s.ok() && !read_only) {
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      const auto& moptions = cfd->GetLatestMutableCFOptions();
      // Try to trivially move files down the LSM tree to start from bottommost
      // level when level_compaction_dynamic_level_bytes is enabled. This should
      // only be useful when user is migrating to turning on this option.
      // If a user is migrating from Level Compaction with a smaller level
      // multiplier or from Universal Compaction, there may be too many
      // non-empty levels and the trivial moves here are not sufficed for
      // migration. Additional compactions are needed to drain unnecessary
      // levels.
      //
      // Note that this step moves files down LSM without consulting
      // SSTPartitioner. Further compactions are still needed if
      // the user wants to partition SST files.
      // Note that files moved in this step may not respect the compression
      // option in target level.
      if (cfd->ioptions().compaction_style ==
              CompactionStyle::kCompactionStyleLevel &&
          cfd->ioptions().level_compaction_dynamic_level_bytes &&
          !moptions.disable_auto_compactions) {
        int to_level = cfd->ioptions().num_levels - 1;
        // last level is reserved
        // allow_ingest_behind does not support Level Compaction,
        // and per_key_placement can have infinite compaction loop for Level
        // Compaction. Adjust to_level here just to be safe.
        if (cfd->AllowIngestBehind() ||
            moptions.preclude_last_level_data_seconds > 0) {
          to_level -= 1;
        }
        // Whether this column family has a level trivially moved
        bool moved = false;
        // Fill the LSM starting from to_level and going up one level at a time.
        // Some loop invariants (when last level is not reserved):
        // - levels in (from_level, to_level] are empty, and
        // - levels in (to_level, last_level] are non-empty.
        for (int from_level = to_level; from_level >= 0; --from_level) {
          const std::vector<FileMetaData*>& level_files =
              cfd->current()->storage_info()->LevelFiles(from_level);
          if (level_files.empty() || from_level == 0) {
            continue;
          }
          assert(from_level <= to_level);
          // Trivial move files from `from_level` to `to_level`
          if (from_level < to_level) {
            if (!moved) {
              // lsm_state will look like "[1,2,3,4,5,6,0]" for an LSM with
              // 7 levels
              std::string lsm_state = "[";
              for (int i = 0; i < cfd->ioptions().num_levels; ++i) {
                lsm_state += std::to_string(
                    cfd->current()->storage_info()->NumLevelFiles(i));
                if (i < cfd->ioptions().num_levels - 1) {
                  lsm_state += ",";
                }
              }
              lsm_state += "]";
              ROCKS_LOG_WARN(immutable_db_options_.info_log,
                             "[%s] Trivially move files down the LSM when open "
                             "with level_compaction_dynamic_level_bytes=true,"
                             " lsm_state: %s (Files are moved only if DB "
                             "Recovery is successful).",
                             cfd->GetName().c_str(), lsm_state.c_str());
              moved = true;
            }
            ROCKS_LOG_WARN(
                immutable_db_options_.info_log,
                "[%s] Moving %zu files from from_level-%d to from_level-%d",
                cfd->GetName().c_str(), level_files.size(), from_level,
                to_level);
            VersionEdit edit;
            edit.SetColumnFamily(cfd->GetID());
            for (const FileMetaData* f : level_files) {
              edit.DeleteFile(from_level, f->fd.GetNumber());
              // Keeps f->temperature, which can be different from
              // `last_level_temperature`
              edit.AddExistingFile(to_level, *f, kProvenanceMovedBetweenLevels);
              ROCKS_LOG_WARN(immutable_db_options_.info_log,
                             "[%s] Moving #%" PRIu64
                             " from from_level-%d to from_level-%d %" PRIu64
                             " bytes\n",
                             cfd->GetName().c_str(), f->fd.GetNumber(),
                             from_level, to_level, f->fd.GetFileSize());
            }
            recovery_ctx->UpdateVersionEdits(cfd, edit);
          }
          --to_level;
        }
      }
    }
  }
  if (is_new_db) {
    // Already set up DB ID in NewDB
  } else if (immutable_db_options_.write_dbid_to_manifest && recovery_ctx) {
    VersionEdit edit;
    s = SetupDBId(write_options, read_only, is_new_db, is_retry, &edit);
    // best_efforts_recovery rebuilds CURRENT/MANIFEST as the side-effect
    // of LogAndApplyForRecovery emitting an edit, so the optimization is
    // disabled there (see optimize_manifest_for_recovery doc).
    const bool optimize_manifest_for_recovery =
        mutable_db_options_.optimize_manifest_for_recovery &&
        !immutable_db_options_.UsesBestEffortsRecoveryPath();
    if (!optimize_manifest_for_recovery || edit.HasDbId()) {
      recovery_ctx->UpdateVersionEdits(
          versions_->GetColumnFamilySet()->GetDefault(), edit);
    } else {
      TEST_SYNC_POINT("DBImpl::Recovery:SkippedNoopEdit:SetupDBId");
    }
  } else {
    s = SetupDBId(write_options, read_only, is_new_db, is_retry, nullptr);
  }
  assert(!s.ok() || !db_id_.empty());
  ROCKS_LOG_INFO(immutable_db_options_.info_log, "DB ID: %s\n", db_id_.c_str());
  if (s.ok() && !read_only) {
    s = MaybeUpdateNextFileNumber(recovery_ctx);
  }
  if (s.ok() && !read_only) {
    OptionsFileSelection selection;
    s = VersionSet::ResolveOptionsFileNumber(
        GetName(), immutable_db_options_.fs.get(),
        versions_->options_file_manifest_state(),
        recovery_ctx->existing_db_files_,
        immutable_db_options_.track_options_file_number_in_manifest ||
            versions_->has_committed_options_file_number(),
        &selection);
    if (s.ok() && !selection.selected_by_manifest) {
      versions_->ApplyLegacyOptionsFileNumber(selection.file_number);
    }
    if (s.ok() && selection.used_fallback) {
      ROCKS_LOG_WARN(immutable_db_options_.info_log,
                     "No usable committed OPTIONS file; using tracked "
                     "OPTIONS-%06" PRIu64,
                     selection.file_number);
    }
    if (s.ok() && immutable_db_options_.compaction_service == nullptr) {
      for (uint64_t number : selection.rejected_tracked_file_numbers) {
        Status delete_s = env_->DeleteFile(OptionsFileName(GetName(), number));
        if (!delete_s.ok() && !delete_s.IsNotFound()) {
          ROCKS_LOG_WARN(immutable_db_options_.info_log,
                         "Unable to delete uncommitted OPTIONS-%06" PRIu64
                         ": %s",
                         number, delete_s.ToString().c_str());
        }
      }
    }
  }

  if (s.ok() && !read_only) {
    // TODO: share file descriptors (FSDirectory) with SetDirectories above
    std::map<std::string, std::shared_ptr<FSDirectory>> created_dirs;
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      s = cfd->AddDirectories(&created_dirs);
      if (!s.ok()) {
        return s;
      }
    }
  }

  std::vector<std::string> files_in_wal_dir;
  if (s.ok()) {
    // Initial max_total_in_memory_state_ before recovery wals. Log recovery
    // may check this value to decide whether to flush.
    max_total_in_memory_state_ = 0;
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      const auto& mutable_cf_options = cfd->GetLatestMutableCFOptions();
      max_total_in_memory_state_ += mutable_cf_options.write_buffer_size *
                                    mutable_cf_options.max_write_buffer_number;
    }

    SequenceNumber next_sequence(kMaxSequenceNumber);
    default_cf_handle_ = new ColumnFamilyHandleImpl(
        versions_->GetColumnFamilySet()->GetDefault(), this, &mutex_);
    default_cf_internal_stats_ = default_cf_handle_->cfd()->internal_stats();

    // Recover from all newer log files than the ones named in the
    // descriptor (new log files may have been added by the previous
    // incarnation without registering them in the descriptor).
    //
    // Note that prev_log_number() is no longer used, but we pay
    // attention to it in case we are recovering a database
    // produced by an older version of rocksdb.
    auto wal_dir = immutable_db_options_.GetWalDir();
    if (!immutable_db_options_.UsesBestEffortsRecoveryPath()) {
      IOOptions io_opts;
      io_opts.do_not_recurse = true;
      s = immutable_db_options_.fs->GetChildren(
          wal_dir, io_opts, &files_in_wal_dir, /*IODebugContext*=*/nullptr);
    }
    if (s.IsNotFound()) {
      return Status::InvalidArgument("wal_dir not found", wal_dir);
    } else if (!s.ok()) {
      return s;
    }

    std::unordered_map<uint64_t, std::string> wal_files;
    for (const auto& file : files_in_wal_dir) {
      uint64_t number;
      FileType type;
      if (ParseFileName(file, &number, &type) && type == kWalFile) {
        if (is_new_db) {
          return Status::Corruption(
              "While creating a new Db, wal_dir contains "
              "existing log file: ",
              file);
        } else {
          wal_files[number] = LogFileName(wal_dir, number);
        }
      }
    }

    if (immutable_db_options_.track_and_verify_wals && !is_new_db &&
        !immutable_db_options_.UsesBestEffortsRecoveryPath() &&
        wal_files.empty()) {
      return Status::Corruption("Opening an existing DB with no WAL files");
    }

    if (immutable_db_options_.track_and_verify_wals_in_manifest) {
      if (!immutable_db_options_.UsesBestEffortsRecoveryPath()) {
        // Verify WALs in MANIFEST.
        s = versions_->GetWalSet().CheckWals(env_, wal_files);
      }  // else since best effort recovery does not recover from WALs, no need
         // to check WALs.
    } else if (!versions_->GetWalSet().GetWals().empty() && !read_only) {
      // Tracking is disabled, clear previously tracked WALs from MANIFEST,
      // otherwise, in the future, if WAL tracking is enabled again,
      // since the WALs deleted when WAL tracking is disabled are not persisted
      // into MANIFEST, WAL check may fail. A read-only open skips this: it has
      // no recovery context and cannot write the MANIFEST, so the next
      // writable open clears the tracked WALs.
      //
      // Intentionally NOT gated by optimize_manifest_for_recovery:
      // this edit is safety-critical for a future re-enable of WAL tracking,
      // even though it can look noop-ish under the current session.
      VersionEdit edit;
      WalNumber max_wal_number =
          versions_->GetWalSet().GetWals().rbegin()->first;
      edit.DeleteWalsBefore(max_wal_number + 1);
      assert(recovery_ctx != nullptr);
      assert(versions_->GetColumnFamilySet() != nullptr);
      recovery_ctx->UpdateVersionEdits(
          versions_->GetColumnFamilySet()->GetDefault(), edit);
    }
    if (!s.ok()) {
      return s;
    }

    if (!wal_files.empty()) {
      if (error_if_wal_file_exists) {
        for (const auto& wal_file : wal_files) {
          bool has_data = false;
          s = WalFileHasData(wal_file.first, wal_file.second, &has_data);
          if (!s.ok()) {
            return s;
          }
          if (has_data) {
            return Status::Corruption(
                "The db was opened in readonly mode with "
                "error_if_wal_file_exists flag but a non-empty WAL file "
                "already exists");
          }
        }
      } else if (error_if_data_exists_in_wals) {
        for (auto& wal_file : wal_files) {
          bool has_data = false;
          s = WalFileHasData(wal_file.first, wal_file.second, &has_data);
          if (s.ok()) {
            if (has_data) {
              return Status::Corruption(
                  "error_if_data_exists_in_wals is set but there are data "
                  " in WAL files.");
            }
          }
        }
      }
    }

    if (!wal_files.empty()) {
      // Recover in the order in which the wals were generated
      std::vector<uint64_t> wals;
      wals.reserve(wal_files.size());
      for (const auto& wal_file : wal_files) {
        wals.push_back(wal_file.first);
      }
      std::sort(wals.begin(), wals.end());

      bool corrupted_wal_found = false;
      s = RecoverLogFiles(wals, &next_sequence, read_only, is_retry,
                          &corrupted_wal_found, recovery_ctx);
      if (corrupted_wal_found && recovered_seq != nullptr) {
        *recovered_seq = next_sequence;
      }
      if (recovery_ctx != nullptr) {
        recovery_ctx->max_wal_number_ = wals.back();
      }
      if (!s.ok()) {
        // Clear memtables if recovery failed
        for (auto cfd : *versions_->GetColumnFamilySet()) {
          cfd->CreateNewMemtable(kMaxSequenceNumber);
        }
      }
    }
  }

  if (read_only) {
    TEST_SYNC_POINT("DBImpl::Recover:BeforeReadOnlyLegacyOptionsDirectoryScan");
    std::vector<std::string> filenames;
    if (s.ok()) {
      const std::string normalized_dbname = NormalizePath(dbname_);
      const std::string normalized_wal_dir =
          NormalizePath(immutable_db_options_.GetWalDir());
      if (immutable_db_options_.UsesBestEffortsRecoveryPath()) {
        filenames = std::move(files_in_dbname);
      } else if (normalized_dbname == normalized_wal_dir) {
        filenames = std::move(files_in_wal_dir);
      } else {
        IOOptions io_opts;
        io_opts.do_not_recurse = true;
        s = immutable_db_options_.fs->GetChildren(
            GetName(), io_opts, &filenames, /*IODebugContext*=*/nullptr);
      }
    }
    if (s.ok()) {
      OptionsFileSelection selection;
      s = VersionSet::ResolveOptionsFileNumber(
          GetName(), immutable_db_options_.fs.get(),
          versions_->options_file_manifest_state(), filenames,
          immutable_db_options_.track_options_file_number_in_manifest ||
              versions_->has_committed_options_file_number(),
          &selection);
      if (!s.ok()) {
        return s;
      }
      if (!selection.selected_by_manifest) {
        versions_->ApplyLegacyOptionsFileNumber(selection.file_number);
      }
      if (selection.used_fallback) {
        ROCKS_LOG_WARN(immutable_db_options_.info_log,
                       "No usable committed OPTIONS file; using tracked "
                       "OPTIONS-%06" PRIu64,
                       selection.file_number);
      }
      uint64_t options_file_size = 0;
      if (selection.file_number > 0) {
        s = env_->GetFileSize(OptionsFileName(GetName(), selection.file_number),
                              &options_file_size);
      }
      versions_->options_file_size_ = options_file_size;
    }
  }
  return s;
}

Status DBImpl::PersistentStatsProcessFormatVersion() {
  mutex_.AssertHeld();
  Status s;
  // persist version when stats CF doesn't exist
  bool should_persist_format_version = !persistent_stats_cfd_exists_;
  mutex_.Unlock();
  if (persistent_stats_cfd_exists_) {
    // Check persistent stats format version compatibility. Drop and recreate
    // persistent stats CF if format version is incompatible
    uint64_t format_version_recovered = 0;
    Status s_format = DecodePersistentStatsVersionNumber(
        this, StatsVersionKeyType::kFormatVersion, &format_version_recovered);
    uint64_t compatible_version_recovered = 0;
    Status s_compatible = DecodePersistentStatsVersionNumber(
        this, StatsVersionKeyType::kCompatibleVersion,
        &compatible_version_recovered);
    // abort reading from existing stats CF if any of following is true:
    // 1. failed to read format version or compatible version from disk
    // 2. sst's format version is greater than current format version, meaning
    // this sst is encoded with a newer RocksDB release, and current compatible
    // version is below the sst's compatible version
    if (!s_format.ok() || !s_compatible.ok() ||
        (kStatsCFCurrentFormatVersion < format_version_recovered &&
         kStatsCFCompatibleFormatVersion < compatible_version_recovered)) {
      if (!s_format.ok() || !s_compatible.ok()) {
        ROCKS_LOG_WARN(
            immutable_db_options_.info_log,
            "Recreating persistent stats column family since reading "
            "persistent stats version key failed. Format key: %s, compatible "
            "key: %s",
            s_format.ToString().c_str(), s_compatible.ToString().c_str());
      } else {
        ROCKS_LOG_WARN(
            immutable_db_options_.info_log,
            "Recreating persistent stats column family due to corrupted or "
            "incompatible format version. Recovered format: %" PRIu64
            "; recovered format compatible since: %" PRIu64 "\n",
            format_version_recovered, compatible_version_recovered);
      }
      s = DropColumnFamily(persist_stats_cf_handle_);
      if (s.ok()) {
        s = DestroyColumnFamilyHandle(persist_stats_cf_handle_);
      }
      ColumnFamilyHandle* handle = nullptr;
      if (s.ok()) {
        ColumnFamilyOptions cfo;
        OptimizeForPersistentStats(&cfo);
        s = CreateColumnFamilyImpl(ReadOptions(Env::IOActivity::kDBOpen),
                                   WriteOptions(Env::IOActivity::kDBOpen), cfo,
                                   kPersistentStatsColumnFamilyName, &handle);
      }
      if (s.ok()) {
        persist_stats_cf_handle_ = static_cast<ColumnFamilyHandleImpl*>(handle);
        // should also persist version here because old stats CF is discarded
        should_persist_format_version = true;
      }
    }
  }
  if (should_persist_format_version) {
    // Persistent stats CF being created for the first time, need to write
    // format version key
    WriteBatch batch;
    if (s.ok()) {
      s = batch.Put(persist_stats_cf_handle_, kFormatVersionKeyString,
                    std::to_string(kStatsCFCurrentFormatVersion));
    }
    if (s.ok()) {
      s = batch.Put(persist_stats_cf_handle_, kCompatibleVersionKeyString,
                    std::to_string(kStatsCFCompatibleFormatVersion));
    }
    if (s.ok()) {
      // TODO: plumb Env::IOActivity, Env::IOPriority
      WriteOptions wo;
      wo.low_pri = true;
      wo.no_slowdown = true;
      wo.sync = false;
      s = Write(wo, &batch);
    }
  }
  mutex_.Lock();
  return s;
}

Status DBImpl::InitPersistStatsColumnFamily() {
  mutex_.AssertHeld();
  assert(!persist_stats_cf_handle_);
  ColumnFamilyData* persistent_stats_cfd =
      versions_->GetColumnFamilySet()->GetColumnFamily(
          kPersistentStatsColumnFamilyName);
  persistent_stats_cfd_exists_ = persistent_stats_cfd != nullptr;

  Status s;
  if (persistent_stats_cfd != nullptr) {
    // We are recovering from a DB which already contains persistent stats CF,
    // the CF is already created in VersionSet::ApplyOneVersionEdit, but
    // column family handle was not. Need to explicitly create handle here.
    persist_stats_cf_handle_ =
        new ColumnFamilyHandleImpl(persistent_stats_cfd, this, &mutex_);
  } else {
    mutex_.Unlock();
    ColumnFamilyHandle* handle = nullptr;
    ColumnFamilyOptions cfo;
    OptimizeForPersistentStats(&cfo);
    s = CreateColumnFamilyImpl(ReadOptions(Env::IOActivity::kDBOpen),
                               WriteOptions(Env::IOActivity::kDBOpen), cfo,
                               kPersistentStatsColumnFamilyName, &handle);
    persist_stats_cf_handle_ = static_cast<ColumnFamilyHandleImpl*>(handle);
    mutex_.Lock();
  }
  return s;
}

Status DBImpl::LogAndApplyForRecovery(RecoveryContext& recovery_ctx) {
  mutex_.AssertHeld();
  // descriptor_log_ is normally null after Recover, but when
  // reuse_manifest_on_open is set VersionSet::Recover may have already
  // bound a log::Writer to the existing MANIFEST for append, and DB::Open may
  // already have logged kBlogWalsMayExist.
  assert(versions_->descriptor_log_ == nullptr ||
         immutable_db_options_.reuse_manifest_on_open ||
         immutable_db_options_.use_blog_format_for_wals);
  const ReadOptions read_options(Env::IOActivity::kDBOpen);
  const WriteOptions write_options(Env::IOActivity::kDBOpen);

  if (versions_->force_new_manifest_on_open_ &&
      !recovery_ctx.HasVersionEdits()) {
    VersionEdit edit;
    ColumnFamilyData* default_cfd =
        versions_->GetColumnFamilySet()->GetDefault();
    assert(default_cfd);
    recovery_ctx.UpdateVersionEdits(default_cfd, edit);
  }

  // Appended to a MANIFEST that is already current, the recovery edits must
  // persist all or nothing: the WAL deletion edit without another column
  // family's recovery flush result loses that column family's WAL data.
  // Recovery ignores an incomplete trailing atomic group.
  if (recovery_ctx.recovery_edits_append_to_current_manifest_) {
    uint32_t remaining = 0;
    for (const auto& edit_list : recovery_ctx.edit_lists_) {
      for ([[maybe_unused]] VersionEdit* edit : edit_list) {
        ++remaining;
      }
    }
    if (remaining > 1) {
      for (auto& edit_list : recovery_ctx.edit_lists_) {
        for (VersionEdit* edit : edit_list) {
          edit->MarkAtomicGroup(--remaining);
        }
      }
    }
  }

  Status s = versions_->LogAndApply(recovery_ctx.cfds_, read_options,
                                    write_options, recovery_ctx.edit_lists_,
                                    &mutex_, directories_.GetDbDir());
  if (s.ok()) {
    versions_->force_new_manifest_on_open_ = false;
  }
  return s;
}

void DBImpl::InvokeWalFilterIfNeededOnColumnFamilyToWalNumberMap() {
  if (immutable_db_options_.wal_filter == nullptr) {
    return;
  }
  assert(immutable_db_options_.wal_filter != nullptr);
  WalFilter& wal_filter = *(immutable_db_options_.wal_filter);

  std::map<std::string, uint32_t> cf_name_id_map;
  std::map<uint32_t, uint64_t> cf_lognumber_map;
  assert(versions_);
  assert(versions_->GetColumnFamilySet());
  for (auto cfd : *versions_->GetColumnFamilySet()) {
    assert(cfd);
    cf_name_id_map.insert(std::make_pair(cfd->GetName(), cfd->GetID()));
    cf_lognumber_map.insert(std::make_pair(cfd->GetID(), cfd->GetLogNumber()));
  }

  wal_filter.ColumnFamilyLogNumberMap(cf_lognumber_map, cf_name_id_map);
}

bool DBImpl::InvokeWalFilterIfNeededOnWalRecord(uint64_t wal_number,
                                                const std::string& wal_fname,
                                                log::Reader::Reporter& reporter,
                                                Status& status,
                                                bool& stop_replay,
                                                WriteBatch& batch) {
  if (immutable_db_options_.wal_filter == nullptr) {
    return true;
  }
  assert(immutable_db_options_.wal_filter != nullptr);
  WalFilter& wal_filter = *(immutable_db_options_.wal_filter);

  WriteBatch new_batch;
  bool batch_changed = false;

  bool process_current_record = true;

  WalFilter::WalProcessingOption wal_processing_option =
      wal_filter.LogRecordFound(wal_number, wal_fname, batch, &new_batch,
                                &batch_changed);

  switch (wal_processing_option) {
    case WalFilter::WalProcessingOption::kContinueProcessing:
      // do nothing, proceeed normally
      break;
    case WalFilter::WalProcessingOption::kIgnoreCurrentRecord:
      // skip current record
      process_current_record = false;
      break;
    case WalFilter::WalProcessingOption::kStopReplay:
      // skip current record and stop replay
      process_current_record = false;
      stop_replay = true;
      break;
    case WalFilter::WalProcessingOption::kCorruptedRecord: {
      status = Status::Corruption("Corruption reported by Wal Filter ",
                                  wal_filter.Name());
      MaybeIgnoreError(&status);
      if (!status.ok()) {
        process_current_record = false;
        reporter.Corruption(batch.GetDataSize(), status);
      }
      break;
    }
    case WalFilter::WalProcessingOption::kWalProcessingOptionMax:
    default: {
      // logical error which should not happen. If RocksDB throws, we would
      // just do `throw std::logic_error`.
      assert(false);
      status = Status::NotSupported(
          "Unknown WalProcessingOption returned by Wal Filter ",
          wal_filter.Name());
      MaybeIgnoreError(&status);
      if (!status.ok()) {
        // Skip current record and stop replay. The error fails the recovery.
        process_current_record = false;
        stop_replay = true;
      }
      break;
    }
  }

  if (!process_current_record) {
    return false;
  }

  if (batch_changed) {
    // Make sure that the count in the new batch is
    // within the orignal count.
    int new_count = WriteBatchInternal::Count(&new_batch);
    int original_count = WriteBatchInternal::Count(&batch);
    if (new_count > original_count) {
      ROCKS_LOG_FATAL(
          immutable_db_options_.info_log,
          "Recovering log #%" PRIu64
          " mode %d log filter %s returned "
          "more records (%d) than original (%d) which is not allowed. "
          "Aborting recovery.",
          wal_number, static_cast<int>(immutable_db_options_.wal_recovery_mode),
          wal_filter.Name(), new_count, original_count);
      status = Status::NotSupported(
          "More than original # of records "
          "returned by Wal Filter ",
          wal_filter.Name());
      return false;
    }
    // Set the same sequence number in the new_batch
    // as the original batch.
    WriteBatchInternal::SetSequence(&new_batch,
                                    WriteBatchInternal::Sequence(&batch));
    batch = new_batch;
  }
  return true;
}

void DBOpenLogRecordReadReporter::Corruption(size_t bytes, const Status& s,
                                             uint64_t log_number) {
  ROCKS_LOG_WARN(info_log, "%s%s: dropping %d bytes; %s",
                 (status == nullptr ? "(ignoring error) " : ""), fname,
                 static_cast<int>(bytes), s.ToString().c_str());
  if (status != nullptr && status->ok()) {
    *status = s;
    corrupted_wal_number_ = log_number;
  }
}

void DBOpenLogRecordReadReporter::UnrecoverableError(size_t bytes,
                                                     const Status& s,
                                                     uint64_t log_number) {
  ROCKS_LOG_ERROR(info_log, "%s: cannot read %d bytes; %s", fname,
                  static_cast<int>(bytes), s.ToString().c_str());
  if (unrecoverable_status != nullptr && unrecoverable_status->ok()) {
    *unrecoverable_status = s;
    corrupted_wal_number_ = log_number;
    has_unrecoverable_error_ = true;
  }
}

void DBOpenLogRecordReadReporter::ToleratedCorruption(size_t bytes,
                                                      const Status& s,
                                                      uint64_t /*log_number*/) {
  ROCKS_LOG_WARN(info_log, "%s: dropping %d bytes (tolerated); %s", fname,
                 static_cast<int>(bytes), s.ToString().c_str());
}

void DBOpenLogRecordReadReporter::OldLogRecord(size_t bytes) {
  if (old_log_record != nullptr) {
    *old_log_record = true;
  }
  ROCKS_LOG_WARN(info_log, "%s: dropping %d bytes; possibly recycled", fname,
                 static_cast<int>(bytes));
}

// REQUIRES: wal_numbers are sorted in ascending order
Status DBImpl::RecoverLogFiles(const std::vector<uint64_t>& wal_numbers,
                               SequenceNumber* next_sequence, bool read_only,
                               bool is_retry, bool* corrupted_wal_found,
                               RecoveryContext* recovery_ctx) {
  mutex_.AssertHeld();

  std::unordered_map<int, VersionEdit> version_edits;
  int job_id = 0;
  uint64_t min_wal_number = 0;
  SetupLogFilesRecovery(wal_numbers, &version_edits, &job_id, &min_wal_number);

  Status status = ProcessLogFiles(
      wal_numbers, read_only, is_retry, min_wal_number, job_id, next_sequence,
      &version_edits, corrupted_wal_found, recovery_ctx);

  FinishLogFilesRecovery(job_id, status);
  return status;
}

void DBImpl::SetupLogFilesRecovery(
    const std::vector<uint64_t>& wal_numbers,
    std::unordered_map<int, VersionEdit>* version_edits, int* job_id,
    uint64_t* min_wal_number) {
  assert(version_edits);
  assert(job_id);
  assert(min_wal_number);
  // No need to refcount because iteration is under mutex
  for (auto cfd : *versions_->GetColumnFamilySet()) {
    VersionEdit edit;
    edit.SetColumnFamily(cfd->GetID());
    version_edits->insert({cfd->GetID(), edit});
  }

  *job_id = next_job_id_.fetch_add(1);
  {
    auto stream = event_logger_.Log();
    stream << "job" << *job_id;
    stream << "event" << "recovery_started";
    stream << "wal_files";
    stream.StartArray();
    for (auto wal_number : wal_numbers) {
      stream << wal_number;
    }
    stream.EndArray();
  }

  // No-op for immutable_db_options_.wal_filter == nullptr.
  InvokeWalFilterIfNeededOnColumnFamilyToWalNumberMap();

  *min_wal_number = MinLogNumberToKeep();
  if (!allow_2pc()) {
    // In non-2pc mode, we skip WALs that do not back unflushed data.
    *min_wal_number =
        std::max(*min_wal_number, versions_->MinLogNumberWithUnflushedData());
  }
}

Status DBImpl::ProcessLogFiles(
    const std::vector<uint64_t>& wal_numbers, bool read_only, bool is_retry,
    uint64_t min_wal_number, int job_id, SequenceNumber* next_sequence,
    std::unordered_map<int, VersionEdit>* version_edits,
    bool* corrupted_wal_found, RecoveryContext* recovery_ctx) {
  Status status;

  bool stop_replay_by_wal_filter = false;
  bool stop_replay_for_corruption = false;
  bool flushed = false;
  uint64_t corrupted_wal_number = kMaxSequenceNumber;
  PredecessorWALInfo predecessor_wal_info;

  for (auto wal_number : wal_numbers) {
    // Detecting early break on the next iteration after `wal_number` has been
    // advanced since this `wal_number` doesn't affect follow-up handling after
    // breaking out of the for loop.
    if (!status.ok()) {
      break;
    }
    SequenceNumber prev_next_sequence = *next_sequence;
    if (status.ok()) {
      status =
          ProcessLogFile(wal_number, min_wal_number, is_retry, read_only,
                         job_id, next_sequence, &stop_replay_for_corruption,
                         &stop_replay_by_wal_filter, &corrupted_wal_number,
                         corrupted_wal_found, version_edits, &flushed,
                         predecessor_wal_info, recovery_ctx);
    }
    if (status.ok()) {
      status = CheckSeqnoNotSetBackDuringRecovery(prev_next_sequence,
                                                  *next_sequence);
    }
  }

  if (status.ok()) {
    status = MaybeHandleStopReplayForCorruptionForInconsistency(
        stop_replay_for_corruption, corrupted_wal_number);
  }

  if (status.ok()) {
    status = MaybeFlushFinalMemtableOrRestoreActiveLogFiles(
        wal_numbers, read_only, job_id, flushed, version_edits, recovery_ctx);
  }
  return status;
}

Status DBImpl::ProcessLogFile(
    uint64_t wal_number, uint64_t min_wal_number, bool is_retry, bool read_only,
    int job_id, SequenceNumber* next_sequence, bool* stop_replay_for_corruption,
    bool* stop_replay_by_wal_filter, uint64_t* corrupted_wal_number,
    bool* corrupted_wal_found,
    std::unordered_map<int, VersionEdit>* version_edits, bool* flushed,
    PredecessorWALInfo& predecessor_wal_info, RecoveryContext* recovery_ctx) {
  assert(stop_replay_by_wal_filter);

  // Variable initialization starts
  Status status;
  bool old_log_record = false;

  DBOpenLogRecordReadReporter reporter;
  std::unique_ptr<WalReader> reader;

  std::string fname =
      LogFileName(immutable_db_options_.GetWalDir(), wal_number);

  auto logFileDropped = [this, &fname]() {
    uint64_t bytes;
    if (env_->GetFileSize(fname, &bytes).ok()) {
      auto info_log = immutable_db_options_.info_log.get();
      ROCKS_LOG_WARN(info_log, "%s: dropping %d bytes", fname.c_str(),
                     static_cast<int>(bytes));
    }
  };

  std::string scratch;
  Slice record;
  uint64_t record_checksum;
  const UnorderedMap<uint32_t, size_t>& running_ts_sz =
      versions_->GetRunningColumnFamiliesTimestampSize();

  // We need to track `last_seqno_observed` in addition to `next_sequence` since
  // `last_seqno_observed != *next_sequence` when there are multiple key-value
  // pairs in one WAL entry
  SequenceNumber last_seqno_observed = 0;
  bool blog_wal_registered = false;
  // Variable initialization ends

  if (wal_number < min_wal_number) {
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "Skipping log #%" PRIu64
                   " since it is older than min log to keep #%" PRIu64,
                   wal_number, min_wal_number);
    assert(status.ok());
    return status;
  }

  SetupLogFileProcessing(wal_number);

  if (*stop_replay_by_wal_filter) {
    logFileDropped();
    assert(status.ok());
    return status;
  }

  // Fired before the reader is created (not just before the read loop)
  // because reader creation already performs the first block read for format
  // detection.
  TEST_SYNC_POINT_CALLBACK("DBImpl::RecoverLogFiles:BeforeReadWal",
                           /*cb_arg=*/nullptr);
  Status init_status = InitializeLogReader(
      wal_number, is_retry, fname, *stop_replay_for_corruption, min_wal_number,
      predecessor_wal_info, &old_log_record, &status, &reporter, reader);

  if (!init_status.ok()) {
    assert(reader == nullptr);
    // `reader` was not created so nothing could have updated `status`
    assert(status.ok());
    status.PermitUncheckedError();
    // With `paranoid_checks == false`, a WAL that cannot be opened is skipped
    // and recovery continues with the next WAL
    MaybeIgnoreError(&init_status);
    return init_status;
  }

  while (reader) {
    if (*stop_replay_by_wal_filter) {
      break;
    }

    bool read_record = reader->ReadRecord(
        &record, &scratch, immutable_db_options_.wal_recovery_mode,
        &record_checksum);

    // `reader->ReadRecord` will change `status` through reporter in `reader`
    // when a corruption is encountered
    // FIXME(hx235): consolidate `read_record` and `status`
    if (!read_record || !status.ok()) {
      break;
    }

    // FIXME(hx235): consolidate `process_status` and `status`
    SequenceNumber prev_next_sequence = *next_sequence;
    Status process_status = ProcessLogRecord(
        record, reader, running_ts_sz, wal_number, fname, read_only, job_id,
        logFileDropped, &reporter, &record_checksum, &last_seqno_observed,
        next_sequence, stop_replay_for_corruption, &status,
        stop_replay_by_wal_filter, version_edits, flushed, &blog_wal_registered,
        recovery_ctx);

    if (!process_status.ok()) {
      return process_status;
    } else if (Status seqno_check_status = CheckSeqnoNotSetBackDuringRecovery(
                   prev_next_sequence, *next_sequence);
               !seqno_check_status.ok()) {
      // Sequence number being set back indicates a serious software bug, the DB
      // should not be opened in this case.
      return seqno_check_status;
    } else if (*stop_replay_for_corruption) {
      break;
    }
  }

  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Recovered to log #%" PRIu64 " next seq #%" PRIu64, wal_number,
                 *next_sequence);

  // Registered during replay (RegisterReplayedBlogFile()). Its replayed
  // records end here: every replayed BlobIndex into it lies below.
  if (recovery_ctx != nullptr && blog_wal_registered) {
    assert(reader);
    blog_file_registry_.SetLogicalBodySize(
        wal_number, reader->GetVerificationSize(/*physical_file_size=*/0));
  }

  if (status.ok()) {
    status = UpdatePredecessorWALInfo(wal_number, last_seqno_observed, fname,
                                      reader.get(), predecessor_wal_info);
  }

  if (!status.ok() || old_log_record) {
    status = HandleNonOkStatusOrOldLogRecord(
        wal_number, next_sequence, status, reporter, &old_log_record,
        stop_replay_for_corruption, corrupted_wal_number, corrupted_wal_found);
  }

  FinishLogFileProcessing(status, next_sequence);

  return status;
}

void DBImpl::SetupLogFileProcessing(uint64_t wal_number) {
  // The previous incarnation may not have written any MANIFEST
  // records after allocating this log number.  So we manually
  // update the file number allocation counter in VersionSet.
  versions_->MarkFileNumberUsed(wal_number);

  ROCKS_LOG_INFO(immutable_db_options_.info_log,
                 "Recovering log #%" PRIu64 " mode %d", wal_number,
                 static_cast<int>(immutable_db_options_.wal_recovery_mode));
}

Status DBImpl::InitializeLogReader(
    uint64_t wal_number, bool is_retry, std::string& fname,
    bool stop_replay_for_corruption, uint64_t min_wal_number,
    const PredecessorWALInfo& predecessor_wal_info, bool* const old_log_record,
    Status* const reporter_status, DBOpenLogRecordReadReporter* reporter,
    std::unique_ptr<WalReader>& reader) {
  assert(old_log_record);
  assert(reporter_status);
  assert(reporter);

  Status status;

  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    status = fs_->NewSequentialFile(
        fname, fs_->OptimizeForLogRead(file_options_), &file, nullptr);
    if (!status.ok()) {
      return status;
    }
    file_reader.reset(new SequentialFileReader(
        std::move(file), fname, immutable_db_options_.log_readahead_size,
        io_tracer_, /*listeners=*/{}, /*rate_limiter=*/nullptr,
        /*verify_and_reconstruct_read=*/is_retry));
  }

  // Create the log reader.
  reporter->env = env_;
  reporter->info_log = immutable_db_options_.info_log.get();
  reporter->fname = fname.c_str();
  reporter->old_log_record = old_log_record;
  // Unsupported formats and I/O errors are surfaced regardless of the
  // corruption-tolerance settings applied to `status` below.
  reporter->unrecoverable_status = reporter_status;
  if (!immutable_db_options_.paranoid_checks ||
      immutable_db_options_.wal_recovery_mode ==
          WALRecoveryMode::kSkipAnyCorruptedRecords) {
    reporter->status = nullptr;
  } else {
    reporter->status = reporter_status;
  }
  // We intentially make log::Reader do checksumming even if
  // paranoid_checks==false so that corruptions cause entire commits
  // to be skipped instead of propagating bad information (like overly
  // large sequence numbers).
  std::unique_ptr<WalReaderOpenState> pending_open;
  reader = NewWalReader(
      immutable_db_options_.info_log, std::move(file_reader), reporter,
      true /*checksum*/, wal_number,
      immutable_db_options_.track_and_verify_wals, stop_replay_for_corruption,
      min_wal_number, predecessor_wal_info, /*buffered=*/false, &pending_open);
  if (reader != nullptr) {
    // To resolve references to the WAL.
    reader->SetRetainPreambleBlobs(WalBlobRetention::kOffsets);
  }
  return status;
}

Status DBImpl::ProcessLogRecord(
    Slice record, const std::unique_ptr<WalReader>& reader,
    const UnorderedMap<uint32_t, size_t>& running_ts_sz, uint64_t wal_number,
    const std::string& fname, bool read_only, int job_id,
    const std::function<void()>& logFileDropped,
    DBOpenLogRecordReadReporter* reporter, uint64_t* record_checksum,
    SequenceNumber* last_seqno_observed, SequenceNumber* next_sequence,
    bool* stop_replay_for_corruption, Status* status,
    bool* stop_replay_by_wal_filter,
    std::unordered_map<int, VersionEdit>* version_edits, bool* flushed,
    bool* blog_wal_registered, RecoveryContext* recovery_ctx) {
  assert(reporter);
  assert(last_seqno_observed);
  assert(stop_replay_for_corruption);
  assert(status);
  assert(stop_replay_by_wal_filter);
  assert(blog_wal_registered);

  Status process_status;
  bool has_valid_writes = false;
  WriteBatch batch;
  std::unique_ptr<WriteBatch> new_batch;
  WriteBatch* batch_to_use = nullptr;

  if (record.size() < WriteBatchInternal::kHeader) {
    reporter->Corruption(record.size(),
                         Status::Corruption("log record too small"));
    assert(process_status.ok());
    return process_status;
  }

  process_status = InitializeWriteBatchForLogRecord(
      record, reader, running_ts_sz, &batch, new_batch, batch_to_use,
      record_checksum);
  if (!process_status.ok()) {
    return process_status;
  }
  assert(batch_to_use);

  *last_seqno_observed = WriteBatchInternal::Sequence(batch_to_use);

  if (*last_seqno_observed > kMaxSequenceNumber) {
    reporter->Corruption(
        record.size(),
        Status::Corruption("sequence " + std::to_string(*last_seqno_observed) +
                           " is too large"));
    assert(process_status.ok());
    return process_status;
  }

  MaybeReviseStopReplayForCorruption(*last_seqno_observed, next_sequence,
                                     stop_replay_for_corruption);
  if (*stop_replay_for_corruption) {
    logFileDropped();
    assert(process_status.ok());
    return process_status;
  }

  // A WalFilter sees the batch as written, so it must never see a BlobIndex
  // into the WAL, whatever column family the entry belongs to: such a batch
  // fails the open before the filter sees it. paranoid_checks=false keeps
  // what a batch inserts up to an error, but a batch whose replayed entries
  // reference the WAL must be validated whole first; entries of column
  // families flushed past the WAL are not replayed, so theirs do not count.
  // Legacy-format WALs hold no such references.
  if (reader->GetPreambleBlobs() != nullptr &&
      ((immutable_db_options_.wal_filter != nullptr &&
        BatchReferencesWal(batch_to_use->Data(), wal_number)) ||
       (!immutable_db_options_.paranoid_checks &&
        WriteBatchInternal::ReplayInsertsWalReference(
            batch_to_use->Data(), wal_number,
            column_family_memtables_.get())))) {
    return Status::NotSupported(
        std::string(immutable_db_options_.wal_filter != nullptr
                        ? "wal_filter"
                        : "paranoid_checks=false") +
        " is not supported with " + fname +
        ", which holds values written with blob_direct_write_v2");
  }
  // For the default case of wal_filter == nullptr, always performs no-op
  // and returns true.
  if (!InvokeWalFilterIfNeededOnWalRecord(wal_number, fname, *reporter, *status,
                                          *stop_replay_by_wal_filter,
                                          *batch_to_use)) {
    assert(process_status.ok());
    return process_status;
  }
  // The read loop stops on a non-OK `status`, and the WAL filter returns true
  // only with an OK `status`.
  assert(status->ok());

  assert(process_status.ok());
  WalBlobReplay wal_blob_replay;
  wal_blob_replay.blobs = reader->GetPreambleBlobs();
  wal_blob_replay.drop_unresolved = immutable_db_options_.wal_recovery_mode ==
                                    WALRecoveryMode::kSkipAnyCorruptedRecords;
  Status register_status;
  if (!*blog_wal_registered && wal_blob_replay.blobs != nullptr) {
    // Registered at the first replayed reference to the WAL, before a
    // recovery flush can read blob values from it. Read-only instances have
    // no `recovery_ctx`; their memtables still read the file.
    wal_blob_replay.on_first_reference = [&]() {
      *blog_wal_registered = true;
      register_status =
          RegisterReplayedBlogFile(wal_number, *reader, recovery_ctx);
      return register_status;
    };
  }
  process_status = InsertLogRecordToMemtable(
      batch_to_use, wal_number, next_sequence, &has_valid_writes, read_only,
      wal_blob_replay.blobs != nullptr ? &wal_blob_replay : nullptr);
  if (!register_status.ok() || (immutable_db_options_.blob_direct_write_v2 &&
                                process_status.IsNotSupported())) {
    // A failed registration (which the insert returns), or a blob reference
    // the option cannot resolve: fails the open in every recovery mode.
    return process_status;
  }
  for (const std::string& what : wal_blob_replay.dropped) {
    reporter->Corruption(record.size(), Status::Corruption(what));
  }
  MaybeIgnoreError(&process_status);
  // We are treating this as a failure while reading since we read valid
  // blocks that do not form coherent data
  if (!process_status.ok()) {
    reporter->Corruption(record.size(), process_status);
    process_status = Status::OK();
    return process_status;
  }

  process_status = MaybeWriteLevel0TableForRecovery(
      has_valid_writes, read_only, wal_number, job_id, next_sequence,
      version_edits, flushed, recovery_ctx);

  return process_status;
}

// We create a new batch and initialize with a valid prot_info_ to store
// the data checksum
Status DBImpl::InitializeWriteBatchForLogRecord(
    Slice record, const std::unique_ptr<WalReader>& reader,
    const UnorderedMap<uint32_t, size_t>& running_ts_sz, WriteBatch* batch,
    std::unique_ptr<WriteBatch>& new_batch, WriteBatch*& batch_to_use,
    uint64_t* record_checksum) {
  assert(batch);
  assert(record_checksum);

  Status status = WriteBatchInternal::SetContents(batch, record);
  if (!status.ok()) {
    return status;
  }

  const UnorderedMap<uint32_t, size_t>& record_ts_sz =
      reader->GetRecordedTimestampSize();
  status = HandleWriteBatchTimestampSizeDifference(
      batch, running_ts_sz, record_ts_sz,
      TimestampSizeConsistencyMode::kReconcileInconsistency, seq_per_batch_,
      batch_per_txn_, &new_batch);
  if (!status.ok()) {
    return status;
  }

  bool batch_updated = new_batch != nullptr;
  batch_to_use = batch_updated ? new_batch.get() : batch;
  TEST_SYNC_POINT_CALLBACK(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:batch", batch_to_use);
  TEST_SYNC_POINT_CALLBACK(
      "DBImpl::RecoverLogFiles:BeforeUpdateProtectionInfo:checksum",
      record_checksum);
  status = WriteBatchInternal::UpdateProtectionInfo(
      batch_to_use, 8 /* bytes_per_key */,
      batch_updated ? nullptr : record_checksum);

  return status;
}

void DBImpl::MaybeReviseStopReplayForCorruption(
    SequenceNumber sequence, SequenceNumber const* const next_sequence,
    bool* stop_replay_for_corruption) {
  if (immutable_db_options_.wal_recovery_mode ==
      WALRecoveryMode::kPointInTimeRecovery) {
    assert(next_sequence);
    assert(stop_replay_for_corruption);
    // In point-in-time recovery mode, if sequence id of log files are
    // consecutive, we continue recovery despite corruption. This could
    // happen when we open and write to a corrupted DB, where sequence id
    // will start from the last sequence id we recovered.
    if (sequence == *next_sequence) {
      *stop_replay_for_corruption = false;
    }
  }
}

Status DBImpl::InsertLogRecordToMemtable(WriteBatch* batch_to_use,
                                         uint64_t wal_number,
                                         SequenceNumber* next_sequence,
                                         bool* has_valid_writes, bool read_only,
                                         WalBlobReplay* wal_blob_replay) {
  // If column family was not found, it might mean that the WAL write
  // batch references to the column family that was dropped after the
  // insert. We don't want to fail the whole write batch in that case --
  // we just ignore the update.
  // That's why we set ignore missing column families to true
  assert(batch_to_use);
  assert(has_valid_writes);
  Status status = WriteBatchInternal::InsertInto(
      batch_to_use, column_family_memtables_.get(), &flush_scheduler_,
      &trim_history_scheduler_, wal_number, this, next_sequence,
      has_valid_writes, seq_per_batch_, batch_per_txn_,
      /*selected_cf_ids=*/nullptr, wal_blob_replay);

  // Check WriteBufferManager global limit during recovery.
  // When multiple RocksDB instances share a WriteBufferManager, a recovering
  // instance could exceed the global memory limit. Schedule flushes when needed
  // to prevent OOM during WAL recovery.
  //
  // Skip scheduling in read-only mode since flushes cannot be performed and
  // the scheduler would never be drained, causing assertion failures on
  // duplicate ScheduleWork() calls.
  //
  // TODO: Currently we schedule all CFs with non-empty memtables for flush
  // (similar to the atomic_flush=false path in the normal write flow). This
  // may produce more, smaller L0 files in some CFs. A future improvement
  // could flush only the oldest CF or pick CFs more selectively to reduce
  // unnecessary L0 file creation.
  if (status.ok() && *has_valid_writes && !read_only &&
      immutable_db_options_.enforce_write_buffer_manager_during_recovery &&
      write_buffer_manager_ != nullptr &&
      write_buffer_manager_->ShouldFlush()) {
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      if (cfd->mem() != nullptr && cfd->mem()->GetFirstSequenceNumber() != 0 &&
          !cfd->mem()->HasFlushScheduled()) {
        cfd->mem()->MarkFlushScheduled();
        flush_scheduler_.ScheduleWork(cfd);
      }
    }
  }

  return status;
}

Status DBImpl::MaybeWriteLevel0TableForRecovery(
    bool has_valid_writes, bool read_only, uint64_t wal_number, int job_id,
    SequenceNumber const* const next_sequence,
    std::unordered_map<int, VersionEdit>* version_edits, bool* flushed,
    RecoveryContext* recovery_ctx) {
  assert(next_sequence);
  assert(version_edits);
  assert(flushed);

  Status status;
  if (has_valid_writes && !read_only) {
    // we can do this because this is called before client has access to the
    // DB and there is only a single thread operating on DB
    ColumnFamilyData* cfd;

    while ((cfd = flush_scheduler_.TakeNextColumnFamily()) != nullptr) {
      cfd->UnrefAndTryDelete();
      // If this asserts, it means that InsertInto failed in
      // filtering updates to already-flushed column families
      assert(cfd->GetLogNumber() <= wal_number);
      (void)wal_number;
      auto iter = version_edits->find(cfd->GetID());
      assert(iter != version_edits->end());
      VersionEdit* edit = &iter->second;
      status = WriteLevel0TableForRecovery(job_id, cfd, cfd->mem(), edit,
                                           recovery_ctx);
      if (!status.ok()) {
        // Reflect errors immediately so that conditions like full
        // file-systems cause the DB::Open() to fail.
        return status;
      }
      *flushed = true;

      cfd->CreateNewMemtable(*next_sequence - 1);
    }
  }
  return status;
}

Status DBImpl::HandleNonOkStatusOrOldLogRecord(
    uint64_t wal_number, SequenceNumber const* const next_sequence,
    Status status, const DBOpenLogRecordReadReporter& reporter,
    bool* old_log_record, bool* stop_replay_for_corruption,
    uint64_t* corrupted_wal_number, bool* corrupted_wal_found) {
  assert(!status.ok() || *old_log_record);

  assert(next_sequence);
  assert(old_log_record);
  assert(stop_replay_for_corruption);
  assert(corrupted_wal_number);

  if (status.IsNotSupported()) {
    // We should not treat NotSupported as corruption. It is rather a clear
    // sign that we are processing a WAL that is produced by an incompatible
    // version of the code.
    return status;
  }

  if (immutable_db_options_.wal_recovery_mode ==
      WALRecoveryMode::kSkipAnyCorruptedRecords) {
    // We should ignore all errors unconditionally
    return Status::OK();
  }

  if (status.IsIOError()) {
    if (!immutable_db_options_.paranoid_checks &&
        reporter.HasUnrecoverableError()) {
      return Status::OK();
    }
    if (immutable_db_options_.wal_recovery_mode ==
        WALRecoveryMode::kPointInTimeRecovery) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                      "IOError during point-in-time reading log #%" PRIu64
                      " seq #%" PRIu64
                      ". %s. This likely mean loss of synced WAL, "
                      "thus recovery fails.",
                      wal_number, *next_sequence, status.ToString().c_str());
    }
    return status;
  }

  if (immutable_db_options_.wal_recovery_mode ==
      WALRecoveryMode::kPointInTimeRecovery) {
    // We should ignore the error but not continue replaying
    *old_log_record = false;
    *stop_replay_for_corruption = true;
    // TODO(hx235): have a single source of corrupted WAL number once we
    // consolidate the statuses
    uint64_t reporter_corrupted_wal_number = reporter.GetCorruptedLogNumber();
    *corrupted_wal_number = reporter_corrupted_wal_number != kMaxSequenceNumber
                                ? reporter_corrupted_wal_number
                                : wal_number;
    if (corrupted_wal_found != nullptr) {
      *corrupted_wal_found = true;
    }
    return Status::OK();
  } else {
    assert(immutable_db_options_.wal_recovery_mode ==
               WALRecoveryMode::kTolerateCorruptedTailRecords ||
           immutable_db_options_.wal_recovery_mode ==
               WALRecoveryMode::kAbsoluteConsistency);
    return status;
  }
}

Status DBImpl::UpdatePredecessorWALInfo(
    uint64_t wal_number, const SequenceNumber last_seqno_observed,
    const std::string& fname, const WalReader* reader,
    PredecessorWALInfo& predecessor_wal_info) {
  uint64_t bytes;

  Status s = env_->GetFileSize(fname, &bytes);
  if (!s.ok()) {
    return s;
  }

  if (reader != nullptr) {
    bytes = reader->GetVerificationSize(bytes);
  }

  SequenceNumber mock_seqno = kMaxSequenceNumber;
  [[maybe_unused]] std::pair<uint64_t, SequenceNumber*> pair =
      std::make_pair(wal_number, &mock_seqno);
  TEST_SYNC_POINT_CALLBACK("DBImpl::UpdatePredecessorWALInfo", &pair);
  predecessor_wal_info = PredecessorWALInfo(
      wal_number, bytes,
      mock_seqno != kMaxSequenceNumber ? mock_seqno : last_seqno_observed);

  return s;
}

void DBImpl::FinishLogFileProcessing(const Status& status,
                                     const SequenceNumber* next_sequence) {
  if (status.ok()) {
    assert(next_sequence);
    flush_scheduler_.Clear();
    trim_history_scheduler_.Clear();
    auto last_sequence = *next_sequence - 1;
    if ((*next_sequence != kMaxSequenceNumber) &&
        (versions_->LastSequence() <= last_sequence)) {
      versions_->SetLastAllocatedSequence(last_sequence);
      versions_->SetLastPublishedSequence(last_sequence);
      versions_->SetLastSequence(last_sequence);
    }
  }
}

Status DBImpl::MaybeHandleStopReplayForCorruptionForInconsistency(
    bool stop_replay_for_corruption, uint64_t corrupted_wal_number) {
  Status status;

  // Compare the corrupted log number to all columnfamily's current log number.
  // Abort Open() if any column family's log number is greater than
  // the corrupted log number, which means CF contains data beyond the point of
  // corruption. This could during PIT recovery when the WAL is corrupted and
  // some (but not all) CFs are flushed
  // Exclude the PIT case where no log is dropped after the corruption point.
  // This is to cover the case for empty wals after corrupted log, in which we
  // don't reset stop_replay_for_corruption.
  if (stop_replay_for_corruption == true &&
      (immutable_db_options_.wal_recovery_mode ==
           WALRecoveryMode::kPointInTimeRecovery ||
       immutable_db_options_.wal_recovery_mode ==
           WALRecoveryMode::kTolerateCorruptedTailRecords)) {
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      // One special case cause cfd->GetLogNumber() > corrupted_wal_number but
      // the CF is still consistent: If a new column family is created during
      // the flush and the WAL sync fails at the same time, the new CF points to
      // the new WAL but the old WAL is curropted. Since the new CF is empty, it
      // is still consistent. We add the check of CF sst file size to avoid the
      // false positive alert.

      // Note that, the check of (cfd->GetLiveSstFilesSize() > 0) may leads to
      // the ignorance of a very rare inconsistency case caused in data
      // canclation. One CF is empty due to KV deletion. But those operations
      // are in the WAL. If the WAL is corrupted, the status of this CF might
      // not be consistent with others. However, the consistency check will be
      // bypassed due to empty CF.
      // TODO: a better and complete implementation is needed to ensure strict
      // consistency check in WAL recovery including hanlding the tailing
      // issues.
      if (cfd->GetLogNumber() > corrupted_wal_number &&
          cfd->GetLiveSstFilesSize() > 0) {
        ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                        "Column family inconsistency: SST file contains data"
                        " beyond the point of corruption.");
        status = Status::Corruption(
            "Column family inconsistency: SST file contains data"
            " beyond the point of corruption in CF " +
            cfd->GetName() +
            ". WAL recovery stopped at corruption point, but SST files"
            " contain newer data.");
        return status;
      }
    }
  }
  return status;
}

Status DBImpl::MaybeFlushFinalMemtableOrRestoreActiveLogFiles(
    const std::vector<uint64_t>& wal_numbers, bool read_only, int job_id,
    bool flushed, std::unordered_map<int, VersionEdit>* version_edits,
    RecoveryContext* recovery_ctx) {
  assert(version_edits);

  Status status;
  // True if there's any data in the WALs; if not, we can skip re-processing
  // them later
  bool data_seen = false;
  if (!read_only) {
    assert(recovery_ctx != nullptr);
    status = SyncReplayedBlogFiles(*recovery_ctx);
    if (!status.ok()) {
      return status;
    }
    // no need to refcount since client still doesn't have access
    // to the DB and can not drop column families while we iterate
    const WalNumber max_wal_number = wal_numbers.back();
    for (auto cfd : *versions_->GetColumnFamilySet()) {
      auto iter = version_edits->find(cfd->GetID());
      assert(iter != version_edits->end());
      VersionEdit* edit = &iter->second;

      if (cfd->GetLogNumber() > max_wal_number) {
        // Column family cfd has already flushed the data
        // from all wals. Memtable has to be empty because
        // we filter the updates based on wal_number
        // (in WriteBatch::InsertInto)
        assert(cfd->mem()->GetFirstSequenceNumber() == 0);
        assert(edit->NumEntries() == 0);
        continue;
      }

      TEST_SYNC_POINT_CALLBACK(
          "DBImpl::RecoverLogFiles:BeforeFlushFinalMemtable", /*arg=*/nullptr);

      // flush the final memtable (if non-empty)
      if (cfd->mem()->GetFirstSequenceNumber() != 0) {
        // If flush happened in the middle of recovery (e.g. due to memtable
        // being full), we flush at the end. Otherwise we'll need to record
        // where we were on last flush, which make the logic complicated.
        if (flushed || !immutable_db_options_.avoid_flush_during_recovery) {
          status = WriteLevel0TableForRecovery(job_id, cfd, cfd->mem(), edit,
                                               recovery_ctx);
          if (!status.ok()) {
            // Recovery failed
            break;
          }
          flushed = true;

          cfd->CreateNewMemtable(versions_->LastSequence());
        }
        data_seen = true;
      }

      // Update the log number info in the version edit corresponding to this
      // column family. Note that the version edits will be written to MANIFEST
      // together later.
      // writing wal_number in the manifest means that any log file
      // with number strongly less than (wal_number + 1) is already
      // recovered and should be ignored on next reincarnation.
      // Since we already recovered max_wal_number, we want all wals
      // with numbers `<= max_wal_number` (includes this one) to be ignored
      if (flushed || cfd->mem()->GetFirstSequenceNumber() == 0) {
        edit->SetLogNumber(max_wal_number + 1);
      }
    }
    if (status.ok() && flushed) {
      status = AddRecoveryFlushBlogFilesToEdits(*recovery_ctx, version_edits);
    }
    if (status.ok() && (flushed || !data_seen)) {
      // The replayed WALs are obsolete; one that recovery flushes recorded as
      // a blob file stays, referenced by its Versions once the edits are
      // applied, and is renamed by the first purge.
      for (uint64_t blog_file_number : recovery_ctx->replayed_blog_files_) {
        blog_file_registry_.EndWalRole(blog_file_number);
      }
    }
    if (status.ok()) {
      // we must mark the next log number as used, even though it's
      // not actually used. that is because VersionSet assumes
      // VersionSet::next_file_number_ always to be strictly greater than any
      // log number
      versions_->MarkFileNumberUsed(max_wal_number + 1);
      assert(recovery_ctx != nullptr);

      const bool optimize_manifest_for_recovery =
          mutable_db_options_.optimize_manifest_for_recovery &&
          !immutable_db_options_.UsesBestEffortsRecoveryPath();
      for (auto* cfd : *versions_->GetColumnFamilySet()) {
        auto iter = version_edits->find(cfd->GetID());
        assert(iter != version_edits->end());
        const VersionEdit& cf_edit = iter->second;
        if (!optimize_manifest_for_recovery ||
            cf_edit.ShouldEmitPerColumnFamilyRecoveryEdit(
                cfd->GetLogNumber())) {
          recovery_ctx->UpdateVersionEdits(cfd, cf_edit);
        } else {
          TEST_SYNC_POINT("DBImpl::Recovery:SkippedNoopEdit:PerCF");
        }
      }

      if (flushed || !data_seen) {
        const uint64_t new_min_log = max_wal_number + 1;
        VersionEdit wal_deletion;
        bool emit_wal_deletion = false;
        if (immutable_db_options_.track_and_verify_wals_in_manifest &&
            new_min_log > versions_->GetWalSet().GetMinWalNumberToKeep()) {
          wal_deletion.DeleteWalsBefore(new_min_log);
          emit_wal_deletion = true;
        }
        const bool min_log_advances =
            new_min_log > versions_->min_log_number_to_keep();
        if (!allow_2pc() &&
            (!optimize_manifest_for_recovery || min_log_advances)) {
          wal_deletion.SetMinLogNumberToKeep(new_min_log);
          emit_wal_deletion = true;
        }
        assert(versions_->GetColumnFamilySet() != nullptr);
        if (!optimize_manifest_for_recovery || emit_wal_deletion) {
          recovery_ctx->UpdateVersionEdits(
              versions_->GetColumnFamilySet()->GetDefault(), wal_deletion);
        } else {
          TEST_SYNC_POINT("DBImpl::Recovery:SkippedNoopEdit:WalDeletion");
        }
      }
    }
  }

  if (status.ok()) {
    if (data_seen && !flushed) {
      assert(recovery_ctx != nullptr);
      status = RestoreAliveLogFiles(wal_numbers, *recovery_ctx);
    } else if (!wal_numbers.empty() && !read_only &&
               fs_->IsPreallocationSupported()) {
      // If there's no data in the WAL, or we flushed all the data, still
      // truncate the log file. If the process goes into a crash loop before
      // the file is deleted, the preallocated space will never get freed.
      GetLogSizeAndMaybeTruncate(wal_numbers.back(), /*truncate=*/true, nullptr)
          .PermitUncheckedError();
    }
  }
  return status;
}

Status DBImpl::CheckSeqnoNotSetBackDuringRecovery(
    SequenceNumber prev_next_seqno, SequenceNumber current_next_seqno) {
  if (prev_next_seqno == kMaxSequenceNumber ||
      prev_next_seqno <= current_next_seqno) {
    return Status::OK();
  }
  std::string msg =
      "Sequence number is being set backwards during recovery, this is likely "
      "a software bug or a data corruption. Prev next seqno: " +
      std::to_string(prev_next_seqno) +
      " , current next seqno: " + std::to_string(current_next_seqno);
  return Status::Corruption(msg);
}

void DBImpl::FinishLogFilesRecovery(int job_id, const Status& status) {
  event_logger_.Log() << "job" << job_id << "event"
                      << (status.ok() ? "recovery_finished" : "recovery_failed")
                      << "status" << status.ToString();
}

Status DBImpl::GetLogSizeAndMaybeTruncate(uint64_t wal_number, bool truncate,
                                          WalFileNumberSize* log_ptr) {
  WalFileNumberSize log(wal_number);
  std::string fname =
      LogFileName(immutable_db_options_.GetWalDir(), wal_number);
  Status s;
  // This gets the appear size of the wals, not including preallocated space.
  s = env_->GetFileSize(fname, &log.size);
  TEST_SYNC_POINT_CALLBACK("DBImpl::GetLogSizeAndMaybeTruncate:0", /*arg=*/&s);
  if (s.ok() && truncate) {
    std::unique_ptr<FSWritableFile> last_log;
    Status truncate_status = fs_->ReopenWritableFile(
        fname,
        fs_->OptimizeForLogWrite(
            file_options_,
            BuildDBOptions(immutable_db_options_, mutable_db_options_)),
        &last_log, nullptr);
    if (truncate_status.ok()) {
      truncate_status = last_log->Truncate(log.size, IOOptions(), nullptr);
    }
    if (truncate_status.ok()) {
      truncate_status = last_log->Close(IOOptions(), nullptr);
    }
    // Not a critical error if fail to truncate.
    if (!truncate_status.ok() && !truncate_status.IsNotSupported()) {
      ROCKS_LOG_WARN(immutable_db_options_.info_log,
                     "Failed to truncate log #%" PRIu64 ": %s", wal_number,
                     truncate_status.ToString().c_str());
    }
  }
  if (log_ptr) {
    *log_ptr = log;
  }
  return s;
}

Status DBImpl::RestoreAliveLogFiles(const std::vector<uint64_t>& wal_numbers,
                                    const RecoveryContext& recovery_ctx) {
  if (wal_numbers.empty()) {
    return Status::OK();
  }
  Status s;
  mutex_.AssertHeld();
  assert(immutable_db_options_.avoid_flush_during_recovery);
  // Mark these as alive so they'll be considered for deletion later by
  // FindObsoleteFiles()
  wals_total_size_.StoreRelaxed(0);
  wal_empty_ = false;
  uint64_t min_wal_with_unflushed_data =
      versions_->MinLogNumberWithUnflushedData();
  const bool preallocation_supported = fs_->IsPreallocationSupported();
  for (auto wal_number : wal_numbers) {
    const bool registered_during_replay =
        std::find(recovery_ctx.replayed_blog_files_.begin(),
                  recovery_ctx.replayed_blog_files_.end(),
                  wal_number) != recovery_ctx.replayed_blog_files_.end();
    if (!allow_2pc() && wal_number < min_wal_with_unflushed_data) {
      // In non-2pc mode, the WAL files not backing unflushed data are not
      // alive, thus should not be added to the alive_wal_files_.
      if (registered_during_replay) {
        blog_file_registry_.EndWalRole(wal_number);
      }
      continue;
    }
    // We preallocate space for wals, but then after a crash and restart, those
    // preallocated space are not needed anymore. It is likely only the last
    // log has such preallocated space, so we only truncate for the last log.
    WalFileNumberSize log;
    s = GetLogSizeAndMaybeTruncate(wal_number,
                                   /*truncate=*/preallocation_supported &&
                                       (wal_number == wal_numbers.back()),
                                   &log);
    if (!s.ok()) {
      break;
    }
    wals_total_size_.FetchAddRelaxed(log.size);
    alive_wal_files_.push_back(log);
    if (!registered_during_replay &&
        blog_file_registry_.HasEverRegisteredBlogFile() &&
        blog_file_registry_.IsBlogFile(wal_number)) {
      // Recorded as a blob file before this open, and still a WAL; no
      // memtable entry came from it. Takes the WAL's reference only.
      s = blog_file_registry_.AddReplayedBlogFile(wal_number,
                                                  BlogFileRegistry::FileInfo());
      if (!s.ok()) {
        break;
      }
    }
  }
  return s;
}

Status DBImpl::RollForwardBlogWalRenames(bool read_only) {
  if (!blog_file_registry_.HasEverRegisteredBlogFile()) {
    return Status::OK();
  }
  std::vector<uint64_t> file_numbers;
  blog_file_registry_.GetBlogFileNumbers(&file_numbers);
  const uint64_t min_log_number_to_keep = versions_->min_log_number_to_keep();
  const std::string& wal_dir = immutable_db_options_.GetWalDir();
  std::vector<uint64_t> to_rename;
  for (uint64_t file_number : file_numbers) {
    if (file_number >= min_log_number_to_keep) {
      continue;
    }
    // No longer a WAL, so NNNNNN.blob, unless a crash came between the
    // MANIFEST edit that ended its WAL role and the rename, or, for a
    // read-only instance, the owner has not renamed it yet (file deletions
    // disabled there).
    bool exists = false;
    Status s = BlogFileNameExists(LogFileName(wal_dir, file_number), &exists);
    if (!s.ok()) {
      return s;
    }
    if (exists) {
      if (!read_only) {
        to_rename.push_back(file_number);
      }
      continue;
    }
    if (!read_only) {
      const std::string blob_path = BlobFileName(wal_dir, file_number);
      s = BlogFileNameExists(blob_path, &exists);
      if (!s.ok()) {
        return s;
      }
      if (!exists) {
        // As for other missing blob files, whatever paranoid_checks is, the
        // open goes on and reads of the file fail.
        ROCKS_LOG_WARN(immutable_db_options_.info_log,
                       "Missing blob file that was a WAL: %s",
                       blob_path.c_str());
      }
    }
    blog_file_registry_.MarkRenamed(file_number);
  }
  // The DB is not open yet, so file deletions cannot be disabled.
  return RenameFormerBlogWals(to_rename, /*fenced=*/false,
                              /*renamed_any_out=*/nullptr)
             ? Status::OK()
             : Status::IOError(
                   "Failed to rename former WALs to blob files (see info log)");
}

Status DBImpl::BlogFileNameExists(const std::string& path, bool* exists) const {
  assert(exists != nullptr);
  const IOStatus s = fs_->FileExists(path, IOOptions(), /*dbg=*/nullptr);
  *exists = s.ok();
  if (s.ok() || s.IsNotFound() || s.IsPathNotFound()) {
    return Status::OK();
  }
  return s;
}

Status DBImpl::RegisterReplayedBlogFile(uint64_t wal_number,
                                        const WalReader& reader,
                                        RecoveryContext* recovery_ctx) {
  BlogFileRegistry::FileInfo info;
  info.schema_version = reader.GetSchemaVersion();
  info.file_identity = reader.GetFileIdentity().ToString();
  info.blob_compression_compatibility_name =
      reader.GetBlobCompressionCompatibilityName().ToString();
  // Replayed memtable entries may reference blobs in this file.
  Status s = GetWalBlobCompressionManager(
      info.blob_compression_compatibility_name,
      LogFileName(immutable_db_options_.GetWalDir(), wal_number),
      /*manager=*/nullptr);
  if (!s.ok()) {
    return s;
  }
  TEST_SYNC_POINT_CALLBACK("DBImpl::RecoverLogFiles:RegisterBlog", &wal_number);
  s = blog_file_registry_.AddReplayedBlogFile(wal_number, std::move(info));
  if (s.ok() && recovery_ctx != nullptr) {
    recovery_ctx->replayed_blog_files_.push_back(wal_number);
  }
  return s;
}

Status DBImpl::SyncReplayedBlogFiles(const RecoveryContext& recovery_ctx) {
  const FileOptions file_options = fs_->OptimizeForLogWrite(
      file_options_,
      BuildDBOptions(immutable_db_options_, mutable_db_options_));
  for (uint64_t blog_file_number : recovery_ctx.replayed_blog_files_) {
    IOStatus io_s = fs_->SyncFile(
        LogFileName(immutable_db_options_.GetWalDir(), blog_file_number),
        file_options, IOOptions(), immutable_db_options_.use_fsync,
        /*dbg=*/nullptr);
    if (!io_s.ok()) {
      return io_s;
    }
  }
  if (recovery_ctx.replayed_blog_files_.empty()) {
    return Status::OK();
  }
  // The crashed process may not have synced the directory entries either.
  // Nothing else syncs wal_dir before the recovery edits are committed (the
  // recovery flush syncs only its SSTs' directory).
  return directories_.GetWalDir()->FsyncWithDirOptions(
      IOOptions(), /*dbg=*/nullptr,
      DirFsyncOptions(DirFsyncOptions::FsyncReason::kNewFileSynced));
}

Status DBImpl::AddRecoveryFlushBlogFilesToEdits(
    const RecoveryContext& recovery_ctx,
    std::unordered_map<int, VersionEdit>* version_edits) {
  assert(version_edits != nullptr);
  for (const auto& [key, flow] : recovery_ctx.recovery_flush_blog_file_flows_) {
    // As at a regular flush (FlushJob::PreparePromotedBlogFile()): only a
    // file that the column family's SSTs reference, counting everything its
    // flushed memtables held for it.
    if (flow.out_count == 0) {
      continue;
    }
    const uint32_t cf_id = key.first;
    const uint64_t blog_file_number = key.second;
    BlogFileRegistry::FileInfo info;
    if (!blog_file_registry_.GetFileInfo(blog_file_number, &info) ||
        info.logical_body_size == 0) {
      return Status::Corruption("Cannot promote replayed blog WAL #" +
                                std::to_string(blog_file_number) +
                                ": it is not registered with a body size");
    }
    const std::unordered_map<int, VersionEdit>::iterator edit_it =
        version_edits->find(lossless_cast<int>(cf_id));
    assert(edit_it != version_edits->end());
    VersionEdit& edit = edit_it->second;
    BlobFileAddition addition(blog_file_number, flow.in_count, flow.in_bytes,
                              /*checksum_method=*/std::string(),
                              /*checksum_value=*/std::string(),
                              /*physical_blob_file_size=*/0,
                              info.schema_version,
                              std::move(info.file_identity));
    addition.SetBlogWalFile(
        info.logical_body_size,
        std::move(info.blob_compression_compatibility_name));
    edit.AddBlobFile(std::move(addition));
    if (flow.in_count > flow.out_count) {
      edit.AddBlobFileGarbage(blog_file_number, flow.in_count - flow.out_count,
                              flow.in_bytes - flow.out_bytes);
    }
  }
  return Status::OK();
}

Status DBImpl::WriteLevel0TableForRecovery(int job_id, ColumnFamilyData* cfd,
                                           MemTable* mem, VersionEdit* edit,
                                           RecoveryContext* recovery_ctx) {
  mutex_.AssertHeld();
  assert(recovery_ctx != nullptr);
  assert(cfd);
  assert(cfd->imm());
  // The immutable memtable list must be empty.
  assert(std::numeric_limits<uint64_t>::max() ==
         cfd->imm()->GetEarliestMemTableID());

  const uint64_t start_micros = immutable_db_options_.clock->NowMicros();

  FileMetaData meta;
  std::vector<BlobFileAddition> blob_file_additions;

  std::unique_ptr<std::list<uint64_t>::iterator> pending_outputs_inserted_elem(
      new std::list<uint64_t>::iterator(
          CaptureCurrentFileNumberInPendingOutputs()));
  meta.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);
  ReadOptions ro;
  ro.total_order_seek = true;
  ro.io_activity = Env::IOActivity::kDBOpen;
  Arena arena;
  Status s;
  TableProperties table_properties;
  const auto* ucmp = cfd->internal_comparator().user_comparator();
  assert(ucmp);
  const size_t ts_sz = ucmp->timestamp_size();
  const bool logical_strip_timestamp =
      ts_sz > 0 && !cfd->ioptions().persist_user_defined_timestamps;
  // Note that here we treat flush as level 0 compaction in internal stats
  InternalStats::CompactionStats flush_stats(CompactionReason::kFlush,
                                             1 /* count */);
  {
    ScopedArenaPtr<InternalIterator> iter(
        logical_strip_timestamp
            ? mem->NewTimestampStrippingIterator(
                  ro, /*seqno_to_time_mapping=*/nullptr, &arena,
                  /*prefix_extractor=*/nullptr, ts_sz)
            : mem->NewIterator(ro, /*seqno_to_time_mapping=*/nullptr, &arena,
                               /*prefix_extractor=*/nullptr,
                               /*for_flush=*/true));
    ROCKS_LOG_DEBUG(immutable_db_options_.info_log,
                    "[%s] [WriteLevel0TableForRecovery]"
                    " Level-0 table #%" PRIu64 ": started",
                    cfd->GetName().c_str(), meta.fd.GetNumber());

    // Get the latest mutable cf options while the mutex is still locked
    const MutableCFOptions mutable_cf_options_copy =
        cfd->GetLatestMutableCFOptions();
    bool paranoid_file_checks =
        cfd->GetLatestMutableCFOptions().paranoid_file_checks;

    int64_t _current_time = 0;
    immutable_db_options_.clock->GetCurrentTime(&_current_time)
        .PermitUncheckedError();  // ignore error
    const uint64_t current_time = static_cast<uint64_t>(_current_time);
    meta.oldest_ancestor_time = current_time;
    meta.file_creation_time = current_time;
    meta.db_ownership_start_time = current_time;
    meta.data_file_provenance =
        DataFileProvenanceForOrigin(DataFileProvenance::Origin::kFlush);
    meta.epoch_number = cfd->NewEpochNumber();
    {
      auto write_hint = cfd->current()->storage_info()->CalculateSSTWriteHint(
          /*level=*/0,
          immutable_db_options_.calculate_sst_write_lifetime_hint_set);
      mutex_.Unlock();

      SequenceNumber earliest_write_conflict_snapshot;
      std::vector<SequenceNumber> snapshot_seqs;
      LoadSnapshots(&snapshot_seqs, &earliest_write_conflict_snapshot,
                    kMaxSequenceNumber, /*snapshot_release_count=*/nullptr);
      SequenceNumber earliest_snapshot =
          (snapshot_seqs.empty() ? kMaxSequenceNumber : snapshot_seqs.at(0));
      auto snapshot_checker = snapshot_checker_.get();
      if (use_custom_gc_ && snapshot_checker == nullptr) {
        snapshot_checker = DisableGCSnapshotChecker::Instance();
      }
      std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
          range_del_iters;
      auto range_del_iter =
          logical_strip_timestamp
              ? mem->NewTimestampStrippingRangeTombstoneIterator(
                    ro, kMaxSequenceNumber, ts_sz)
              // This is called during recovery, where a live memtable is
              // flushed directly. In this case, no fragmented tombstone list is
              // cached in this memtable yet.
              : mem->NewRangeTombstoneIterator(ro, kMaxSequenceNumber,
                                               false /* immutable_memtable */);
      if (range_del_iter != nullptr) {
        range_del_iters.emplace_back(range_del_iter);
      }

      IOStatus io_s;
      const ReadOptions read_option(Env::IOActivity::kDBOpen);
      const WriteOptions write_option(Env::IO_HIGH, Env::IOActivity::kDBOpen);

      TableBuilderOptions tboptions(
          cfd->ioptions(), mutable_cf_options_copy, read_option, write_option,
          cfd->internal_comparator(), cfd->internal_tbl_prop_coll_factories(),
          GetCompressionFlush(cfd->ioptions(), mutable_cf_options_copy),
          mutable_cf_options_copy.compression_opts, cfd->GetID(),
          cfd->GetName(), 0 /* level */, current_time /* newest_key_time */,
          false /* is_bottommost */, TableFileCreationReason::kRecovery,
          0 /* oldest_key_time */, db_id_, db_session_id_,
          0 /* target_file_size */, meta.fd.GetNumber(), kMaxSequenceNumber,
          dbname_ /* db_name */);
      Version* version = cfd->current();
      version->Ref();
      // A replayed memtable may hold BlobIndex entries into the blog WAL files
      // it was replayed from; meter them to record those files as blob files.
      std::unique_ptr<BlobGarbageMeter> blob_garbage_meter;
      if (mem->ReferencesBlogFiles()) {
        blob_garbage_meter = std::make_unique<BlobGarbageMeter>(
            immutable_db_options_.use_blog_format_for_blobs,
            BlobGarbageMeter::CollectBlobFileSchemaVersions(
                version->storage_info()));
        blob_garbage_meter->SetBlogFileRegistry(&blog_file_registry_);
      }
      TableProperties temp_table_proerties;
      s = BuildTable(
          dbname_, versions_.get(), immutable_db_options_, tboptions,
          file_options_for_compaction_, cfd->table_cache(), iter.get(),
          std::move(range_del_iters), &meta, &blob_file_additions,
          snapshot_seqs, earliest_snapshot, earliest_write_conflict_snapshot,
          kMaxSequenceNumber, snapshot_checker, paranoid_file_checks,
          cfd->internal_stats(), &io_s, io_tracer_,
          BlobFileCreationReason::kRecovery,
          nullptr /* seqno_to_time_mapping */, &event_logger_, job_id,
          &temp_table_proerties /* table_properties */, write_hint,
          nullptr /*full_history_ts_low*/, &blob_callback_, version,
          nullptr /* memtable_payload_bytes */,
          nullptr /* memtable_garbage_bytes */, &flush_stats,
          blob_garbage_meter.get());
      version->Unref();
      if (s.ok() && blob_garbage_meter != nullptr) {
        // Combined over all recovery flushes of the column family into one
        // BlobFileAddition per file once replay has finished
        // (AddRecoveryFlushBlogFilesToEdits()).
        for (const auto& [blob_file_number, flow] :
             blob_garbage_meter->flows()) {
          if (!blog_file_registry_.IsBlogFile(blob_file_number)) {
            continue;
          }
          RecoveryContext::BlogFileFlow& total =
              recovery_ctx->recovery_flush_blog_file_flows_[std::make_pair(
                  cfd->GetID(), blob_file_number)];
          total.in_count += flow.GetInFlow().GetCount();
          total.in_bytes += flow.GetInFlow().GetBytes();
          total.out_count += flow.GetOutFlow().GetCount();
          total.out_bytes += flow.GetOutFlow().GetBytes();
        }
      }
      LogFlush(immutable_db_options_.info_log);
      ROCKS_LOG_DEBUG(immutable_db_options_.info_log,
                      "[%s] [WriteLevel0TableForRecovery]"
                      " Level-0 table #%" PRIu64 ": %" PRIu64 " bytes %s",
                      cfd->GetName().c_str(), meta.fd.GetNumber(),
                      meta.fd.GetFileSize(), s.ToString().c_str());
      mutex_.Lock();

      // TODO(AR) is this ok?
      if (!io_s.ok() && s.ok()) {
        s = io_s;
      }

      uint64_t total_num_entries = mem->NumEntries();
      if (s.ok() && total_num_entries != flush_stats.num_input_records) {
        std::string msg = "Expected " + std::to_string(total_num_entries) +
                          " entries in memtable, but read " +
                          std::to_string(flush_stats.num_input_records);
        ROCKS_LOG_WARN(immutable_db_options_.info_log,
                       "[%s] [JOB %d] Level-0 flush during recover: %s",
                       cfd->GetName().c_str(), job_id, msg.c_str());
        if (immutable_db_options_.flush_verify_memtable_count) {
          s = Status::Corruption(msg);
        }
      }
      const auto& mutable_cf_options = cfd->GetLatestMutableCFOptions();
      if (s.ok() &&
          mutable_cf_options.table_factory->IsRecordCountSupported() &&
          flush_stats.num_output_records != temp_table_proerties.num_entries) {
        std::string msg =
            "Number of keys in flush output SST files does not match "
            "number of keys added to the table. Expected " +
            std::to_string(flush_stats.num_output_records) + " but there are " +
            std::to_string(temp_table_proerties.num_entries) +
            " in output SST files";
        ROCKS_LOG_WARN(immutable_db_options_.info_log,
                       "[%s] [JOB %d] Level-0 flush during recover: %s",
                       cfd->GetName().c_str(), job_id, msg.c_str());
        if (immutable_db_options_.flush_verify_memtable_count) {
          s = Status::Corruption(msg);
        }
      }
    }
  }
  ReleaseFileNumberFromPendingOutputs(pending_outputs_inserted_elem);

  // Note that if file_size is zero, the file has been deleted and
  // should not be added to the manifest.
  const bool has_output = meta.fd.GetFileSize() > 0;

  constexpr int level = 0;

  if (s.ok() && has_output) {
    // Before publishing any recovery edit, make the new SST's directory entry
    // durable. Reused MANIFESTs have no CURRENT update, and fresh MANIFEST
    // publication should not be relied on to order the recovered SST entry.
    s = GetDataDir(cfd, meta.fd.GetPathId())
            ->FsyncWithDirOptions(
                IOOptions(), nullptr,
                DirFsyncOptions(DirFsyncOptions::FsyncReason::kNewFileSynced));
  }

  if (s.ok() && has_output) {
    edit->AddFile(level, meta);

    for (const auto& blob : blob_file_additions) {
      edit->AddBlobFile(blob);
    }

    // For UDT in memtable only feature, move up the cutoff timestamp whenever
    // a flush happens.
    if (logical_strip_timestamp) {
      Slice mem_newest_udt = mem->GetNewestUDT();
      const std::string& full_history_ts_low = cfd->GetFullHistoryTsLow();
      if (full_history_ts_low.empty() ||
          ucmp->CompareTimestamp(mem_newest_udt, full_history_ts_low) >= 0) {
        std::string new_full_history_ts_low;
        GetFullHistoryTsLowFromU64CutoffTs(&mem_newest_udt,
                                           &new_full_history_ts_low);
        edit->SetFullHistoryTsLow(new_full_history_ts_low);
      }
    }
  }

  flush_stats.micros = immutable_db_options_.clock->NowMicros() - start_micros;

  if (has_output) {
    flush_stats.bytes_written = meta.fd.GetFileSize();
    flush_stats.num_output_files = 1;
  }

  for (const BlobFileAddition& blob : edit->GetBlobFileAdditions()) {
    // Promoted blog WAL files are added after replay, and were written by the
    // write path anyway.
    assert(!blob.IsBlogWalFile());
    flush_stats.bytes_written_blob += blob.GetTotalBlobBytes();
    ++flush_stats.num_output_files_blob;
  }

  cfd->internal_stats()->AddCompactionStats(level, Env::Priority::USER,
                                            flush_stats);
  cfd->internal_stats()->AddCFStats(
      InternalStats::BYTES_FLUSHED,
      flush_stats.bytes_written + flush_stats.bytes_written_blob);
  RecordTick(stats_, COMPACT_WRITE_BYTES, meta.fd.GetFileSize());
  return s;
}

Status DB::Open(const Options& options, const std::string& dbname,
                std::unique_ptr<DB>* dbptr) {
  DBOptions db_options(options);
  ColumnFamilyOptions cf_options(options);
  std::vector<ColumnFamilyDescriptor> column_families;
  column_families.emplace_back(kDefaultColumnFamilyName, cf_options);
  if (db_options.persist_stats_to_disk) {
    column_families.emplace_back(kPersistentStatsColumnFamilyName, cf_options);
  }
  std::vector<ColumnFamilyHandle*> handles;
  Status s = DB::Open(db_options, dbname, column_families, &handles, dbptr);
  if (s.ok()) {
    if (db_options.persist_stats_to_disk) {
      assert(handles.size() == 2);
    } else {
      assert(handles.size() == 1);
    }
    // i can delete the handle since DBImpl is always holding a reference to
    // default column family
    if (db_options.persist_stats_to_disk && handles[1] != nullptr) {
      delete handles[1];
    }
    delete handles[0];
  }
  return s;
}

Status DB::Open(const DBOptions& db_options, const std::string& dbname,
                const std::vector<ColumnFamilyDescriptor>& column_families,
                std::vector<ColumnFamilyHandle*>* handles,
                std::unique_ptr<DB>* dbptr) {
  const bool kSeqPerBatch = true;
  const bool kBatchPerTxn = true;
  ThreadStatusUtil::SetEnableTracking(db_options.enable_thread_tracking);
  ThreadStatusUtil::SetThreadOperation(ThreadStatus::OperationType::OP_DBOPEN);
  bool can_retry = false;
  Status s;
  do {
    s = DBImpl::Open(db_options, dbname, column_families, handles, dbptr,
                     !kSeqPerBatch, kBatchPerTxn, can_retry, &can_retry);
  } while (!s.ok() && can_retry);
  ThreadStatusUtil::ResetThreadStatus();
  return s;
}

// TODO: Implement the trimming in flush code path.
// TODO: Perform trimming before inserting into memtable during recovery.
// TODO: Pick files with max_timestamp > trim_ts by each file's timestamp meta
// info, and handle only these files to reduce io.
Status DB::OpenAndTrimHistory(
    const DBOptions& db_options, const std::string& dbname,
    const std::vector<ColumnFamilyDescriptor>& column_families,
    std::vector<ColumnFamilyHandle*>* handles, std::unique_ptr<DB>* dbptr,
    std::string trim_ts) {
  assert(dbptr != nullptr);
  assert(handles != nullptr);
  auto validate_options = [&db_options] {
    if (db_options.avoid_flush_during_recovery) {
      return Status::InvalidArgument(
          "avoid_flush_during_recovery incompatible with "
          "OpenAndTrimHistory");
    }
    return Status::OK();
  };
  auto s = validate_options();
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<DB> db;
  s = DB::Open(db_options, dbname, column_families, handles, &db);
  if (!s.ok()) {
    return s;
  }
  assert(db);
  CompactRangeOptions options;
  options.bottommost_level_compaction =
      BottommostLevelCompaction::kForceOptimized;
  auto db_impl = static_cast_with_check<DBImpl>(db.get());
  for (auto handle : *handles) {
    assert(handle != nullptr);
    auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(handle);
    auto cfd = cfh->cfd();
    assert(cfd != nullptr);
    // Only compact column families with timestamp enabled
    if (cfd->user_comparator() != nullptr &&
        cfd->user_comparator()->timestamp_size() > 0) {
      s = db_impl->CompactRangeInternal(options, handle, nullptr, nullptr,
                                        trim_ts);
      if (!s.ok()) {
        break;
      }
    }
  }
  auto clean_op = [&handles, &db] {
    for (auto handle : *handles) {
      auto temp_s = db->DestroyColumnFamilyHandle(handle);
      assert(temp_s.ok());
    }
    handles->clear();
    db.reset();
  };
  if (!s.ok()) {
    clean_op();
    return s;
  }

  *dbptr = std::move(db);
  return s;
}

IOStatus DBImpl::CreateWALWriter(const DBOptions& db_options,
                                 uint64_t log_file_num,
                                 uint64_t recycle_log_number,
                                 size_t preallocate_block_size,
                                 UnpublishedWAL* new_wal) {
  assert(new_wal);
  assert(new_wal->log_number == 0);
  assert(new_wal->writer == nullptr);
  IOStatus io_s;
  std::unique_ptr<FSWritableFile> lfile;

  FileOptions opt_file_options =
      fs_->OptimizeForLogWrite(file_options_, db_options);
  opt_file_options.write_hint = CalculateWALWriteHint();
  // DB option takes precedence when not kUnknown
  if (immutable_db_options_.wal_write_temperature != Temperature::kUnknown) {
    opt_file_options.temperature = immutable_db_options_.wal_write_temperature;
  }
  std::string wal_dir = immutable_db_options_.GetWalDir();
  std::string log_fname = LogFileName(wal_dir, log_file_num);

  if (recycle_log_number) {
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "reusing log %" PRIu64 " from recycle list\n",
                   recycle_log_number);
    std::string old_log_fname = LogFileName(wal_dir, recycle_log_number);
    TEST_SYNC_POINT("DBImpl::CreateWAL:BeforeReuseWritableFile1");
    TEST_SYNC_POINT("DBImpl::CreateWAL:BeforeReuseWritableFile2");
    io_s = fs_->ReuseWritableFile(log_fname, old_log_fname, opt_file_options,
                                  &lfile, /*dbg=*/nullptr);
  } else {
    io_s = NewWritableFile(fs_.get(), log_fname, &lfile, opt_file_options);
  }

  if (io_s.ok()) {
    // Subsequent attempts to override the hint via SetWriteLifeTimeHint
    // with the very same value will be ignored by the fs.
    lfile->SetWriteLifeTimeHint(opt_file_options.write_hint);
    lfile->SetPreallocationBlockSize(preallocate_block_size);

    const auto& listeners = immutable_db_options_.listeners;
    FileTypeSet tmp_set = immutable_db_options_.checksum_handoff_file_types;
    std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
        std::move(lfile), log_fname, opt_file_options,
        immutable_db_options_.clock, io_tracer_, nullptr /* stats */,
        Histograms::HISTOGRAM_ENUM_MAX /* hist_type */, listeners, nullptr,
        tmp_set.Contains(FileType::kWalFile),
        tmp_set.Contains(FileType::kWalFile)));
    new_wal->log_number = log_file_num;
    if (db_options.use_blog_format_for_wals) {
      int64_t current_time = 0;
      immutable_db_options_.clock->GetCurrentTime(&current_time)
          .PermitUncheckedError();
      // kBlogFileRecycled marks whether this file itself was recycled, not
      // whether the DB has recycling enabled. A fresh file must not carry the
      // flag even when recycle_log_file_num > 0.
      const bool is_recycled = recycle_log_number != 0;
      const bool blob_records = db_options.blob_direct_write_v2;
      // A WAL that may hold blob records declares the built-in compression
      // manager if some column family with blob files compresses them.
      // Otherwise blob records written to it, after blob files or blob
      // compression are enabled while it is active, are uncompressed (see
      // BlogWalWriter).
      std::string blob_compression_compatibility_name;
      if (blob_records &&
          blog_blob_compression_.load(std::memory_order_relaxed)) {
        blob_compression_compatibility_name =
            GetBuiltinV2CompressionManager()->CompatibilityName();
      }
      TEST_SYNC_POINT_CALLBACK(
          "DBImpl::CreateWAL:BlobCompressionCompatibilityName",
          &blob_compression_compatibility_name);
      new_wal->writer = std::make_unique<BlogWalWriter>(
          std::move(file_writer), log_file_num, is_recycled,
          db_options.manual_wal_flush, db_options.wal_compression,
          db_options.blog_wal_streaming_compression,
          db_options.track_and_verify_wals, blob_records,
          blob_compression_compatibility_name, db_options.blog_checksum, db_id_,
          db_session_id_, db_options.db_host_id,
          lossless_cast<uint64_t>(current_time));
    } else {
      // Deliberately still DB-wide: log::Writer needs recyclable record types
      // in every WAL (even fresh ones) so a later reuse stays detectable.
      new_wal->writer = std::make_unique<LegacyWalWriter>(
          std::move(file_writer), log_file_num,
          db_options.recycle_log_file_num > 0, db_options.manual_wal_flush,
          db_options.wal_compression, db_options.track_and_verify_wals,
          /*initial_block_offset=*/0);
    }
  }

  return io_s;
}

IOStatus DBImpl::StartWALFile(const WriteOptions& write_options,
                              const PredecessorWALInfo& predecessor_wal_info,
                              WalWriter* new_log) {
  assert(new_log);
  IOStatus io_s = new_log->WriteFileStart(write_options, predecessor_wal_info);
  TEST_SYNC_POINT_CALLBACK("DBImpl::StartWALFile:AfterWriteFileStart", &io_s);
  return io_s;
}

IOStatus DBImpl::CreateWAL(const DBOptions& db_options,
                           const WriteOptions& write_options,
                           uint64_t log_file_num, uint64_t recycle_log_number,
                           size_t preallocate_block_size,
                           const PredecessorWALInfo& predecessor_wal_info,
                           WalWriter** new_log) {
  assert(new_log);
  assert(*new_log == nullptr);
  UnpublishedWAL wal;
  IOStatus io_s = CreateWALWriter(db_options, log_file_num, recycle_log_number,
                                  preallocate_block_size, &wal);
  if (io_s.ok()) {
    io_s = StartWALFile(write_options, predecessor_wal_info, wal.writer.get());
  }
  if (io_s.ok()) {
    *new_log = wal.writer.release();
  }
  return io_s;
}

bool DBImpl::AsyncWALPrecreateEnabled() const {
  return immutable_db_options_.async_wal_precreate &&
         immutable_db_options_.recycle_log_file_num == 0;
}

struct AsyncWALPrecreateContext {
  DBImpl* db = nullptr;
  DBOptions db_options;
  uint64_t log_number = 0;
  size_t preallocate_block_size = 0;
};

void DBImpl::MaybeScheduleAsyncWALPrecreate(size_t preallocate_block_size) {
  mutex_.AssertHeld();

  if (!AsyncWALPrecreateEnabled() ||
      shutting_down_.load(std::memory_order_acquire) ||
      error_handler_.IsBGWorkStopped() ||
      async_wal_precreate_state_ != AsyncWALPrecreateState::kNotScheduled) {
    return;
  }

  async_wal_precreate_wal_.Reset();
  async_wal_precreate_wal_.log_number = versions_->NewFileNumber();
  async_wal_precreate_state_ = AsyncWALPrecreateState::kScheduled;

  auto* ctx = new AsyncWALPrecreateContext();
  ctx->db = this;
  ctx->db_options = BuildDBOptions(immutable_db_options_, mutable_db_options_);
  ctx->log_number = async_wal_precreate_wal_.log_number;
  ctx->preallocate_block_size = preallocate_block_size;
  env_->Schedule(&DBImpl::BGWorkAsyncWALPrecreate, ctx, Env::Priority::HIGH,
                 nullptr);
}

DBImpl::UnpublishedWAL DBImpl::WaitForAsyncWALPrecreate() {
  mutex_.AssertHeld();
  UnpublishedWAL result;

  if (!AsyncWALPrecreateEnabled()) {
    return result;
  }

  TEST_SYNC_POINT("DBImpl::WaitForAsyncWALPrecreate:Begin");
  bool waited = false;
  uint64_t wait_start_micros = 0;
  while (async_wal_precreate_state_ == AsyncWALPrecreateState::kScheduled) {
    TEST_SYNC_POINT("DBImpl::WaitForAsyncWALPrecreate:BeforeWait");
    if (!waited) {
      waited = true;
      wait_start_micros = immutable_db_options_.clock->NowMicros();
      RecordTick(stats_, WAL_PRECREATE_WAITED);
    }
    bg_cv_.Wait();
  }
  if (waited) {
    RecordTick(stats_, WAL_PRECREATE_WAIT_MICROS,
               immutable_db_options_.clock->NowMicros() - wait_start_micros);
  }

  if (async_wal_precreate_state_ == AsyncWALPrecreateState::kReady) {
    result = std::move(async_wal_precreate_wal_);
    async_wal_precreate_state_ = AsyncWALPrecreateState::kNotScheduled;
    RecordTick(stats_, WAL_PRECREATE_HIT);
    return result;
  }

  assert(async_wal_precreate_state_ == AsyncWALPrecreateState::kNotScheduled);
  RecordTick(stats_, WAL_PRECREATE_MISS);
  return result;
}

void DBImpl::BGWorkAsyncWALPrecreate(void* arg) {
  TEST_SYNC_POINT("DBImpl::BGWorkAsyncWALPrecreate:Start");
  std::unique_ptr<AsyncWALPrecreateContext> ctx(
      static_cast<AsyncWALPrecreateContext*>(arg));
  DBImpl* db = ctx->db;

  UnpublishedWAL new_wal;
  IOStatus io_s = db->CreateWALWriter(ctx->db_options, ctx->log_number,
                                      0 /* recycle_log_number */,
                                      ctx->preallocate_block_size, &new_wal);
  if (!io_s.ok()) {
    RecordTick(db->stats_, WAL_PRECREATE_FAILED);
    ROCKS_LOG_WARN(db->immutable_db_options_.info_log,
                   "Async WAL precreate failed for #%" PRIu64 ": %s",
                   ctx->log_number, io_s.ToString().c_str());
  }

  TEST_SYNC_POINT("DBImpl::BGWorkAsyncWALPrecreate:BeforePublish");
  TEST_SYNC_POINT("DBImpl::BGWorkAsyncWALPrecreate:Publish");
  {
    InstrumentedMutexLock l(&db->mutex_);
    if (db->async_wal_precreate_state_ == AsyncWALPrecreateState::kScheduled &&
        db->async_wal_precreate_wal_.log_number == ctx->log_number) {
      if (io_s.ok()) {
        db->async_wal_precreate_wal_ = std::move(new_wal);
        db->async_wal_precreate_state_ = AsyncWALPrecreateState::kReady;
      } else {
        // Async WAL precreation is best-effort. Clear the slot so foreground
        // rotation falls back to normal synchronous WAL creation.
        db->async_wal_precreate_wal_.Reset();
        db->async_wal_precreate_state_ = AsyncWALPrecreateState::kNotScheduled;
      }
    }
    db->bg_cv_.SignalAll();
  }
  TEST_SYNC_POINT("DBImpl::BGWorkAsyncWALPrecreate:Done");
}

void DBImpl::TrackExistingDataFiles(
    const std::vector<std::string>& existing_data_files) {
  TrackOrUntrackFiles(existing_data_files, /*track=*/true);
}

Status DBImpl::Open(const DBOptions& db_options, const std::string& dbname,
                    const std::vector<ColumnFamilyDescriptor>& column_families,
                    std::vector<ColumnFamilyHandle*>* handles,
                    std::unique_ptr<DB>* dbptr, const bool seq_per_batch,
                    const bool batch_per_txn, const bool is_retry,
                    bool* can_retry) {
  const WriteOptions write_options(Env::IOActivity::kDBOpen);
  const ReadOptions read_options(Env::IOActivity::kDBOpen);

  Status s;
  for (const ColumnFamilyDescriptor& cf : column_families) {
    s = ValidateCompactionFilterOptions(cf.options);
    if (!s.ok()) {
      return s;
    }
    if (seq_per_batch && DeclaresMergeBeforeFilter(cf.options)) {
      return MergeBeforeFilterTransactionError();
    }
  }
  s = ValidateOptionsByTable(db_options, column_families);
  if (!s.ok()) {
    return s;
  }

  s = ValidateOptions(db_options, column_families);
  if (!s.ok()) {
    return s;
  }
  if (seq_per_batch && db_options.enable_pipelined_write) {
    return Status::NotSupported(
        "enable_pipelined_write is incompatible with seq_per_batch "
        "(WritePrepared and WriteUnprepared transactions)");
  }

  *dbptr = nullptr;
  assert(handles);
  handles->clear();

  size_t max_write_buffer_size = 0;
  MinAndMaxPreserveSeconds preserve_info;
  for (const auto& cf : column_families) {
    max_write_buffer_size =
        std::max(max_write_buffer_size, cf.options.write_buffer_size);
    preserve_info.Combine(cf.options);
  }

  auto impl = std::make_unique<DBImpl>(db_options, dbname, seq_per_batch,
                                       batch_per_txn);
  if (!impl->immutable_db_options_.info_log) {
    s = impl->init_logger_creation_s_;
    return s;
  } else {
    assert(impl->init_logger_creation_s_.ok());
  }
  s = impl->env_->CreateDirIfMissing(impl->immutable_db_options_.GetWalDir());
  if (s.ok()) {
    std::vector<std::string> paths;
    for (auto& db_path : impl->immutable_db_options_.db_paths) {
      paths.emplace_back(db_path.path);
    }
    for (auto& cf : column_families) {
      for (auto& cf_path : cf.options.cf_paths) {
        paths.emplace_back(cf_path.path);
      }
    }
    for (const auto& path : paths) {
      s = impl->env_->CreateDirIfMissing(path);
      if (!s.ok()) {
        break;
      }
    }

    // For recovery from NoSpace() error, we can only handle
    // the case where the database is stored in a single path
    if (paths.size() <= 1) {
      impl->error_handler_.EnableAutoRecovery();
    }
  }
  if (s.ok()) {
    s = impl->CreateArchivalDirectory();
  }
  if (s.ok() &&
      impl->immutable_db_options_.use_session_tmp_dir_for_remote_compaction) {
    // Create the session-scoped temporary directory before a CompactionService
    // can create any per-job directory under it.
    s = impl->env_->CreateDirIfMissing(SessionTmpDir(dbname));
  }
  if (!s.ok()) {
    return s;
  }

  impl->wal_in_db_path_ = impl->immutable_db_options_.IsWalDirSameAsDBPath();
  if (impl->immutable_db_options_.blob_direct_write_v2) {
    // Before the first blog WAL file is created, so that it declares the
    // manager. Column families created below with
    // create_missing_column_families count too.
    bool blob_compression = false;
    for (const auto& cf : column_families) {
      blob_compression |= cf.options.enable_blob_files &&
                          cf.options.blob_compression_type != kNoCompression;
    }
    impl->blog_blob_compression_.store(blob_compression,
                                       std::memory_order_relaxed);
  }
  RecoveryContext recovery_ctx;
  DeferredInstrumentedMutexLock options_lock(
      &impl->options_mutex_,
      impl->stats_ != nullptr &&
          impl->immutable_db_options_.info_log != nullptr);
  impl->mutex_.Lock();

  // Handles create_if_missing, error_if_exists
  uint64_t recovered_seq(kMaxSequenceNumber);
  s = impl->Recover(column_families, false /* read_only */,
                    false /* error_if_wal_file_exists */,
                    false /* error_if_data_exists_in_wals */, is_retry,
                    &recovered_seq, &recovery_ctx, can_retry);
  if (s.ok() && impl->immutable_db_options_.use_blog_format_for_wals &&
      !impl->versions_->blog_wals_may_exist()) {
    // Persist the marker before creating the first blog-format WAL.
    VersionEdit edit;
    edit.SetBlogWalsMayExist();
    s = impl->versions_->LogAndApply(
        impl->versions_->GetColumnFamilySet()->GetDefault(), read_options,
        write_options, &edit, &impl->mutex_, impl->directories_.GetDbDir());
    recovery_ctx.recovery_edits_append_to_current_manifest_ = s.ok();
  }
  if (s.ok()) {
    uint64_t new_log_number = impl->versions_->NewFileNumber();
    WalWriter* new_log = nullptr;
    const size_t preallocate_block_size =
        impl->GetWalPreallocateBlockSize(max_write_buffer_size);
    // TODO(hx235): Pass in the correct `predecessor_wal_info` for the first WAL
    // created during DB open with predecessor WALs from previous DB session due
    // to `avoid_flush_during_recovery == true`. This can protect the last WAL
    // recovered.
    const DBOptions db_options_snapshot =
        BuildDBOptions(impl->immutable_db_options_, impl->mutable_db_options_);
    s = impl->CreateWAL(db_options_snapshot, write_options, new_log_number,
                        0 /*recycle_log_number*/, preallocate_block_size,
                        PredecessorWALInfo() /* predecessor_wal_info */,
                        &new_log);
    if (s.ok()) {
      // Prevent log files created by previous instance from being recycled.
      // They might be in alive_log_file_, and might get recycled otherwise.
      impl->min_wal_number_to_recycle_ = new_log_number;
    }
    if (s.ok()) {
      InstrumentedMutexLock wl(&impl->wal_write_mutex_);
      impl->cur_wal_number_ = new_log_number;
      impl->versions_->SetCurrentWalNumber(new_log_number);
      assert(new_log != nullptr);
      assert(impl->logs_.empty());
      impl->logs_.emplace_back(new_log_number, new_log);
    }

    if (s.ok()) {
      impl->alive_wal_files_.emplace_back(impl->cur_wal_number_);
      if (impl->immutable_db_options_.blob_direct_write_v2) {
        impl->blog_file_registry_.AddCreatedBlogFile(
            impl->cur_wal_number_, CreatedBlogFileInfo(*new_log));
      }
      // In WritePrepared there could be gap in sequence numbers. This breaks
      // the trick we use in kPointInTimeRecovery which assumes the first seq in
      // the log right after the corrupted log is one larger than the last seq
      // we read from the wals. To let this trick keep working, we add a dummy
      // entry with the expected sequence to the first log right after recovery.
      // In non-WritePrepared case also the new log after recovery could be
      // empty, and thus missing the consecutive seq hint to distinguish
      // middle-log corruption to corrupted-log-remained-after-recovery. This
      // case also will be addressed by a dummy write. GetUpdatesSince() also
      // relies on this write: it gives the new WAL a real start sequence, so
      // WalManager::RetainProbableWalFiles() can skip the WALs that recovery
      // did not replay.
      if (recovered_seq != kMaxSequenceNumber) {
        WriteBatch empty_batch;
        WriteBatchInternal::SetSequence(&empty_batch, recovered_seq);
        uint64_t wal_used;
        uint64_t log_size;
        WalWriter* log_writer = impl->logs_.back().writer;
        WalFileNumberSize& wal_file_number_size = impl->alive_wal_files_.back();

        assert(log_writer->get_log_number() == wal_file_number_size.number);
        impl->mutex_.AssertHeld();
        // The dummy batch is empty and consumes no sequences; its header
        // sequence is only a hint for corruption classification.
        s = impl->WriteToWAL(empty_batch, write_options, log_writer, &wal_used,
                             &log_size, wal_file_number_size, recovered_seq,
                             /*seq_inc=*/0);
        if (s.ok()) {
          // Need to fsync, otherwise it might get lost after a power reset.
          s = impl->FlushWAL(write_options, false);
          TEST_SYNC_POINT_CALLBACK("DBImpl::Open::BeforeSyncWAL", /*arg=*/&s);
          IOOptions opts;
          if (s.ok()) {
            s = WritableFileWriter::PrepareIOOptions(write_options, opts);
          }
          if (s.ok()) {
            s = impl->immutable_db_options_.use_fsync
                    ? log_writer->file()->Fsync(opts)
                    : log_writer->file()->Sync(opts);
          }
        }
      }
    }
    if (s.ok() && impl->immutable_db_options_.use_direct_reads &&
        !impl->wal_in_db_path_ &&
        impl->blog_file_registry_.HasEverRegisteredBlogFile() &&
        (impl->blog_file_registry_.HasReferencedBlogFile() ||
         recovery_ctx.RecordsReplayedBlogFile())) {
      // Blob reads open blog WAL files in wal_dir with direct I/O (see
      // BlobFileCache::OpenBlobFileReader()), so wal_dir must support it as
      // the DB directory must. That is needed while such a file stays
      // readable, whether or not blob_direct_write_v2 is still on: the WAL
      // just created with it, a file the current Versions record as a blob
      // file, a replayed WAL that stays alive, or one that the recovery edits
      // are about to record as a blob file. Files only the MANIFEST's history
      // recorded, and replayed WALs that recovery flushed without keeping,
      // are unreferenced and need no check. The new WAL is the one file
      // known to exist.
      FileOptions probe_options(impl->file_options_);
      probe_options.io_options.type = IOType::kWAL;
      s = VerifyFileOptionsSupported(
          impl->fs_.get(),
          LogFileName(impl->immutable_db_options_.GetWalDir(), new_log_number),
          probe_options,
          "Direct I/O is not supported by the specified wal_dir.");
    }
  }
  if (s.ok()) {
    s = impl->LogAndApplyForRecovery(recovery_ctx);
  }
  // Every WAL from before this open is now below the minimum WAL number to
  // keep, and new WALs use the legacy format, so no blog-format WAL can
  // remain: roll to a new MANIFEST, whose snapshot omits the marker.
  if (s.ok() && !impl->immutable_db_options_.use_blog_format_for_wals &&
      impl->versions_->blog_wals_may_exist() &&
      !impl->immutable_db_options_.UsesBestEffortsRecoveryPath() &&
      recovery_ctx.max_wal_number_ <
          impl->versions_->min_log_number_to_keep()) {
    impl->versions_->ClearBlogWalsMayExist();
    VersionEdit edit;
    s = impl->versions_->LogAndApply(
        impl->versions_->GetColumnFamilySet()->GetDefault(), read_options,
        write_options, &edit, &impl->mutex_, impl->directories_.GetDbDir(),
        /*new_descriptor_log=*/true);
  }

  if (s.ok() && !impl->immutable_db_options_.write_identity_file) {
    // On successful recovery, delete an obsolete IDENTITY file to avoid DB ID
    // inconsistency
    impl->env_->DeleteFile(IdentityFileName(impl->dbname_))
        .PermitUncheckedError();
  }

  if (s.ok() && impl->immutable_db_options_.persist_stats_to_disk) {
    impl->mutex_.AssertHeld();
    s = impl->InitPersistStatsColumnFamily();
  }

  // After reaching the post-recovery seqno but before creating SuperVersions
  // ensure seqno to time mapping is pre-populated as needed.
  if (s.ok() && recovery_ctx.is_new_db_ && preserve_info.IsEnabled()) {
    impl->PrepopulateSeqnoToTimeMapping(preserve_info);
  }

  if (s.ok()) {
    std::vector<ColumnFamilyDescriptor> missing_column_families;
    for (const auto& cf : column_families) {
      if (impl->versions_->GetColumnFamilySet()->GetColumnFamily(cf.name) ==
          nullptr) {
        if (!db_options.create_missing_column_families) {
          s = Status::InvalidArgument("Column family not found", cf.name);
          break;
        }
        missing_column_families.push_back(cf);
      }
    }

    std::vector<ColumnFamilyHandle*> newly_created_handles;
    if (s.ok() && !missing_column_families.empty()) {
      impl->mutex_.Unlock();
      // NOTE: the work normally done in WrapUpCreateColumnFamilies is done
      // separately below. Publish one proposed OPTIONS snapshot for all
      // missing CFs so tracked open does not reintroduce quadratic I/O.
      s = impl->CreateColumnFamiliesImpl(read_options, write_options,
                                         missing_column_families,
                                         &newly_created_handles);
      impl->mutex_.Lock();
    }
    if (!s.ok()) {
      handles->insert(handles->end(), newly_created_handles.begin(),
                      newly_created_handles.end());
    }

    std::unordered_map<std::string, ColumnFamilyHandle*>
        newly_created_handles_by_name;
    for (auto* handle : newly_created_handles) {
      auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handle)->cfd();
      newly_created_handles_by_name.emplace(cfd->GetName(), handle);
    }

    // Set column-family handles in the caller's descriptor order.
    for (const auto& cf : column_families) {
      if (!s.ok()) {
        break;
      }
      auto created = newly_created_handles_by_name.find(cf.name);
      if (created != newly_created_handles_by_name.end()) {
        handles->push_back(created->second);
      } else {
        auto* cfd =
            impl->versions_->GetColumnFamilySet()->GetColumnFamily(cf.name);
        assert(cfd != nullptr);
        handles->push_back(
            new ColumnFamilyHandleImpl(cfd, impl.get(), &impl->mutex_));
        impl->NewThreadStatusCfInfo(cfd);
        SuperVersionContext sv_context(/* create_superversion */ true);
        impl->InstallSuperVersionForConfigChange(cfd, &sv_context);
        sv_context.Clean();
      }
    }
  }

  if (s.ok()) {
    for (size_t i = 0; i < column_families.size(); ++i) {
      const auto& cf = column_families[i];
      auto* cfd = static_cast<ColumnFamilyHandleImpl*>((*handles)[i])->cfd();
      impl->MaybeInitBlobDirectWriteColumnFamily(cfd, cf.options, cf.name);
    }
    // Whatever the options say, so that blob indexes replayed from blog WAL
    // file WALs resolve (BlogFileRegistry).
    for (ColumnFamilyData* cfd : *impl->versions_->GetColumnFamilySet()) {
      cfd->SetBlogFileRegistry(&impl->blog_file_registry_);
    }
    impl->UpdateBlogBlobColumnFamilyState();
  }

  if (s.ok() && impl->immutable_db_options_.persist_stats_to_disk) {
    // Install SuperVersion for hidden column family
    assert(impl->persist_stats_cf_handle_);
    assert(impl->persist_stats_cf_handle_->cfd());
    SuperVersionContext sv_context(/* create_superversion */ true);
    impl->InstallSuperVersionForConfigChange(
        impl->persist_stats_cf_handle_->cfd(), &sv_context);
    sv_context.Clean();
    // try to read format version
    s = impl->PersistentStatsProcessFormatVersion();
  }

  if (s.ok()) {
    for (auto cfd : *impl->versions_->GetColumnFamilySet()) {
      if (!cfd->mem()->IsSnapshotSupported()) {
        impl->is_snapshot_supported_ = false;
      }
      if (cfd->ioptions().merge_operator != nullptr &&
          !cfd->mem()->IsMergeOperatorSupported()) {
        s = Status::InvalidArgument(
            "The memtable of column family %s does not support merge operator "
            "its options.merge_operator is non-null",
            cfd->GetName().c_str());
      }
      if (!s.ok()) {
        break;
      }
    }
  }
  TEST_SYNC_POINT("DBImpl::Open:Opened");
  Status persist_options_status;
  bool cleanup_obsolete_options_files = false;
  if (s.ok()) {
    // Persist RocksDB Options before scheduling the compaction.
    // The WriteOptionsFile() will release and lock the mutex internally.
    persist_options_status =
        impl->WriteOptionsFile(write_options, true /*db_mutex_already_held*/);
    cleanup_obsolete_options_files =
        impl->immutable_db_options_.avoid_unnecessary_blocking_io &&
        impl->immutable_db_options_.compaction_service == nullptr &&
        !impl->disable_delete_obsolete_files_;
    impl->opened_successfully_ = true;
  } else {
    persist_options_status.PermitUncheckedError();
  }
  impl->mutex_.Unlock();

  auto sfm = static_cast<SstFileManagerImpl*>(
      impl->immutable_db_options_.sst_file_manager.get());
  if (s.ok() && sfm) {
    // Set Statistics ptr for SstFileManager to dump the stats of
    // DeleteScheduler.
    sfm->SetStatisticsPtr(impl->immutable_db_options_.statistics);
    ROCKS_LOG_INFO(impl->immutable_db_options_.info_log,
                   "SstFileManager instance %p", sfm);

    impl->TrackExistingDataFiles(recovery_ctx.existing_data_files_);

    // Reserve some disk buffer space. This is a heuristic - when we run out
    // of disk space, this ensures that there is at least write_buffer_size
    // amount of free space before we resume DB writes. In low disk space
    // conditions, we want to avoid a lot of small L0 files due to frequent
    // WAL write failures and resultant forced flushes
    sfm->ReserveDiskBuffer(max_write_buffer_size,
                           impl->immutable_db_options_.db_paths[0].path);
  }

  if (s.ok() &&
      impl->immutable_db_options_.use_session_tmp_dir_for_remote_compaction) {
    // Finish deleting data from the previous DB session before this open can
    // schedule a new compaction in the directory.
    impl->CleanupSessionTmpDir();
  }

  if (s.ok()) {
    // When the DB is stopped, it's possible that there are some .trash files
    // that were not deleted yet, when we open the DB we will find these .trash
    // files and schedule them to be deleted (or delete immediately if
    // SstFileManager was not used).
    // Note that we only start doing this and below delete obsolete file after
    // `TrackExistingDataFiles` are called, the `max_trash_db_ratio` is
    // ineffective otherwise and these files' deletion won't be rate limited
    // which can cause discard stall.
    for (const auto& path : impl->CollectAllDBPaths()) {
      DeleteScheduler::CleanupDirectory(impl->immutable_db_options_.env, sfm,
                                        path)
          .PermitUncheckedError();
    }
    impl->mutex_.Lock();
    // This will do a full scan.
    impl->DeleteObsoleteFiles();
    TEST_SYNC_POINT("DBImpl::Open:AfterDeleteFiles");
    impl->MaybeScheduleFlushOrCompaction();

    if (impl->immutable_db_options_.open_files_async) {
      impl->ScheduleAsyncFileOpening();
    }
    impl->MaybeScheduleAsyncWALPrecreate(
        impl->GetWalPreallocateBlockSize(max_write_buffer_size));
    impl->mutex_.Unlock();
  }

  if (s.ok()) {
    ROCKS_LOG_HEADER(impl->immutable_db_options_.info_log, "DB pointer %p",
                     impl.get());
    LogFlush(impl->immutable_db_options_.info_log);
    if (!impl->WALBufferIsEmpty()) {
      s = impl->FlushWAL(write_options, false);
      if (s.ok()) {
        // Sync is needed otherwise WAL buffered data might get lost after a
        // power reset.
        WalWriter* log_writer = impl->logs_.back().writer;
        IOOptions opts;
        s = WritableFileWriter::PrepareIOOptions(write_options, opts);
        if (s.ok()) {
          s = impl->immutable_db_options_.use_fsync
                  ? log_writer->file()->Fsync(opts)
                  : log_writer->file()->Sync(opts);
        }
      }
    }
    if (s.ok() && !persist_options_status.ok()) {
      s = WrapOptionsPersistenceError(
          persist_options_status,
          "DB::Open() failed --- Unable to persist Options file");
    }
  }
  if (!s.ok()) {
    ROCKS_LOG_WARN(impl->immutable_db_options_.info_log,
                   "DB::Open() failed: %s", s.ToString().c_str());
  }
  if (s.ok()) {
    s = impl->StartPeriodicTaskScheduler();
  }
  if (s.ok()) {
    s = impl->RegisterRecordSeqnoTimeWorker();
  }
  options_lock.Unlock();
  if (cleanup_obsolete_options_files) {
    Status obsolete_options_status =
        impl->DeleteObsoleteOptionsFiles(/*schedule_only=*/s.ok());
    if (!obsolete_options_status.ok()) {
      ROCKS_LOG_WARN(impl->immutable_db_options_.info_log,
                     "Unable to %s obsolete OPTIONS files%s: %s",
                     s.ok() ? "schedule deletion of" : "delete",
                     s.ok() ? "" : " after DB open failure",
                     obsolete_options_status.ToString().c_str());
    }
  }
  if (s.ok()) {
    // Register only after open succeeds and without holding the DB mutex.
    impl->MaybeRegisterFlushInitiator();
    *dbptr = std::move(impl);
  } else {
    for (auto* h : *handles) {
      delete h;
    }
    handles->clear();
  }
  return s;
}

struct AsyncFileOpenContext {
  DBImpl* db = nullptr;
  FileOptions file_options;
  std::vector<Version*> versions;

  AsyncFileOpenContext() = default;
  AsyncFileOpenContext(const AsyncFileOpenContext&) = delete;
  AsyncFileOpenContext& operator=(const AsyncFileOpenContext&) = delete;
  AsyncFileOpenContext(AsyncFileOpenContext&&) = delete;
  AsyncFileOpenContext& operator=(AsyncFileOpenContext&&) = delete;

  ~AsyncFileOpenContext() {
    db->mutex()->AssertHeld();
    for (auto* v : versions) {
      // must unref version before cfd
      ColumnFamilyData* cfd = v->cfd();
      v->Unref();
      cfd->UnrefAndTryDelete();
    }
  }
};

void DBImpl::ScheduleAsyncFileOpening() {
  mutex_.AssertHeld();

  auto* ctx = new AsyncFileOpenContext();
  ctx->db = this;
  ctx->file_options = versions_->file_options();

  for (auto cfd : *versions_->GetColumnFamilySet()) {
    assert(!cfd->IsDropped());
    Version* current = cfd->current();
    VersionStorageInfo* vstorage = current->storage_info();
    bool has_files = false;
    for (int level = 0; level < vstorage->num_levels() && !has_files; level++) {
      has_files = !vstorage->LevelFiles(level).empty();
    }
    if (has_files) {
      cfd->Ref();
      current->Ref();
      ctx->versions.push_back(current);
    }
  }

  bg_async_file_open_state_ = AsyncFileOpenState::kScheduled;

  // since this is a one time job, best to schedule it with high priority
  auto unschedule_callback = [](void* arg) {
    auto* unscheduled_ctx = static_cast<AsyncFileOpenContext*>(arg);
    DBImpl* db = unscheduled_ctx->db;
    db->mutex_.AssertHeld();
    delete unscheduled_ctx;
    db->bg_async_file_open_state_ = AsyncFileOpenState::kComplete;
    db->bg_cv_.SignalAll();
    TEST_SYNC_POINT("DBImpl::UnscheduleAsyncFileOpenCallback");
    TEST_SYNC_POINT("DBImpl::BGWorkAsyncFileOpen:Done");
  };
  env_->Schedule(&DBImpl::BGWorkAsyncFileOpen, ctx, Env::Priority::HIGH,
                 &bg_async_file_open_state_, unschedule_callback);
}

void DBImpl::MarkAsyncFileOpenNotNeeded() {
  mutex_.AssertHeld();
  assert(bg_async_file_open_state_ == AsyncFileOpenState::kNotScheduled);
  bg_async_file_open_state_ = AsyncFileOpenState::kComplete;
}

void DBImpl::BGWorkAsyncFileOpen(void* arg) {
  TEST_SYNC_POINT("DBImpl::BGWorkAsyncFileOpen::Start");

  AsyncFileOpenContext* raw_ctx = static_cast<AsyncFileOpenContext*>(arg);
  DBImpl* db = raw_ctx->db;

  auto deleter = [](AsyncFileOpenContext* p) {
    auto* dbPtr = p->db;
    InstrumentedMutexLock l(&dbPtr->mutex_);
    delete p;
    dbPtr->bg_async_file_open_state_ = AsyncFileOpenState::kComplete;
    dbPtr->bg_cv_.SignalAll();
  };
  std::unique_ptr<AsyncFileOpenContext, decltype(deleter)> ctx(raw_ctx,
                                                               deleter);

  ReadOptions ro;
  for (size_t i = 0; i < ctx->versions.size(); i++) {
    auto* version = ctx->versions[i];
    ColumnFamilyData* cfd = version->cfd();

    // Retained secondary handles remain readable after the primary drops the
    // column family, so their captured Versions still need pinned readers.
    if (cfd->IsDropped() && !db->read_only_) {
      continue;
    }

    VersionStorageInfo* vstorage = version->storage_info();

    MutableCFOptions mutable_cf_options;
    {
      InstrumentedMutexLock l(&db->mutex_);
      mutable_cf_options = cfd->GetLatestMutableCFOptions();
    }
    size_t max_file_size_for_l0_meta_pin =
        MaxFileSizeForL0MetaPin(mutable_cf_options);

    std::vector<std::pair<FileMetaData*, int>> files_meta;
    for (int level = 0; level < vstorage->num_levels(); level++) {
      for (FileMetaData* file_meta : vstorage->LevelFiles(level)) {
        files_meta.emplace_back(file_meta, level);
      }
    }

    Status s = LoadTableHandlersHelper(
        files_meta, cfd->table_cache(), ctx->file_options,
        *vstorage->InternalComparator(), cfd->internal_stats(),
        db->immutable_db_options_.max_file_opening_threads,
        false /* prefetch_index_and_filter_in_cache */, mutable_cf_options,
        max_file_size_for_l0_meta_pin, ro, &db->shutting_down_);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(
          db->immutable_db_options_.info_log,
          "BGWorkAsyncFileOpen: file validation/opening failed for CF %s: %s",
          cfd->GetName().c_str(), s.ToString().c_str());
      InstrumentedMutexLock l(&db->mutex_);
      if (db->read_only_) {
        db->error_handler_.SetBGErrorNoAutoRecovery(
            s, BackgroundErrorReason::kAsyncFileOpen);
      } else {
        db->error_handler_.SetBGError(s, BackgroundErrorReason::kAsyncFileOpen);
      }
      break;
    }
  }
  TEST_SYNC_POINT("DBImpl::BGWorkAsyncFileOpen:Done");
}

}  // namespace ROCKSDB_NAMESPACE
