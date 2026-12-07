//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Repairer does best effort recovery to recover as much data as possible after
// a disaster without compromising consistency. It does not guarantee bringing
// the database to a time consistent state.
//
// Repair process is broken into 4 phases:
// (a) Find files
// (b) Convert logs to tables
// (c) Extract metadata
// (d) Write Descriptor
//
// (a) Find files
//
// The repairer goes through all the files in the directory, and classifies them
// based on their file name. Any file that cannot be identified by name will be
// ignored.
//
// (b) Convert logs to table
//
// Every log file that is active is replayed. All sections of the file where the
// checksum does not match is skipped over. We intentionally give preference to
// data consistency.
//
// (c) Extract metadata
//
// We scan every table to compute
// (1) smallest/largest for the table
// (2) largest sequence number in the table
// (3) oldest blob file referred to by the table (if applicable)
//
// Corrupt original tables may be skipped. Other read errors and every
// validation error in a generated table stop repair.
//
// (d) Write Descriptor
//
// We generate descriptor contents:
//  - log number excludes every WAL included in the repair
//  - next-file-number is set to 1 + largest file number we found
//  - last-sequence-number is set to largest sequence# found across
//    all tables (see 2c)
//  - compaction pointers are cleared
//  - every table file is added at level 0
//
// All recovered column-family metadata is staged and verified before CURRENT is
// replaced. Recovery inputs remain in place until publication succeeds.
//
// Possible optimization 1:
//   (a) Compute total size and use to pick appropriate max-level M
//   (b) Sort tables by largest sequence# in the table
//   (c) For each table: if it overlaps earlier table, place in level-0,
//       else place in level-M.
//   (d) We can provide options for time consistent recovery and unsafe recovery
//       (ignore checksum failure when applicable)
// Possible optimization 2:
//   Store per-table metadata (smallest, largest, largest-seq#, ...)
//   in the table's meta section to speed up ScanTable.

#include <cinttypes>
#include <set>

#include "db/builder.h"
#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "db/version_builder.h"
#include "db/version_edit.h"
#include "db/write_batch_internal.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "file/random_access_file_reader.h"
#include "file/writable_file_writer.h"
#include "logging/logging.h"
#include "options/cf_options.h"
#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "rocksdb/write_buffer_manager.h"
#include "table/meta_blocks.h"
#include "table/unique_id_impl.h"
#include "util/crc32c.h"
#include "util/defer.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {

namespace {

constexpr char kRepairWalSource[] = "rocksdb.repair.wal.source";
// The property stores a length-prefixed DB ID followed by a fixed64 WAL number,
// fixed64 byte size and fixed32 valid-record checksum. TableInfo retains only
// this fingerprint after verifying the owning DB ID.
constexpr size_t kRepairWalFingerprintSize = 20;

bool IsMissingRepairMetadata(const Status& status) {
  return status.IsNotFound() || status.IsPathNotFound();
}

class RepairManifestReporter : public log::Reader::Reporter {
 public:
  explicit RepairManifestReporter(Status& status) : status_(status) {}
  void Corruption(size_t, const Status& error, uint64_t) override {
    if (status_.ok() ||
        ((status_.IsCorruption() || IsMissingRepairMetadata(status_)) &&
         !error.IsCorruption() && !IsMissingRepairMetadata(error))) {
      status_ = error;
    }
  }

 private:
  Status& status_;
};

class RepairColumnFamilyMemTables : public ColumnFamilyMemTablesImpl {
 public:
  explicit RepairColumnFamilyMemTables(ColumnFamilySet* column_families)
      : ColumnFamilyMemTablesImpl(column_families) {}
  bool Seek(uint32_t id) override {
    if (ColumnFamilyMemTablesImpl::Seek(id)) {
      return true;
    }
    ++skipped_references_;
    return false;
  }
  uint64_t skipped_references() const { return skipped_references_; }

 private:
  uint64_t skipped_references_ = 0;
};

DBOptions RepairOptions(const std::string& dbname, const DBOptions& options) {
  DBOptions repaired = SanitizeOptions(dbname, options);
  repaired.write_dbid_to_manifest = true;
  return repaired;
}

class RepairWalCollector : public TablePropertiesCollector {
 public:
  explicit RepairWalCollector(std::string source)
      : source_(std::move(source)) {}
  Status AddUserKey(const Slice&, const Slice&, EntryType, SequenceNumber,
                    uint64_t) override {
    return Status::OK();
  }
  Status Finish(UserCollectedProperties* properties) override {
    (*properties)[kRepairWalSource] = source_;
    return Status::OK();
  }
  UserCollectedProperties GetReadableProperties() const override { return {}; }
  const char* Name() const override { return "RepairWalCollector"; }

 private:
  std::string source_;
};

class RepairWalCollectorFactory : public TablePropertiesCollectorFactory {
 public:
  explicit RepairWalCollectorFactory(std::string source)
      : source_(std::move(source)) {}
  TablePropertiesCollector* CreateTablePropertiesCollector(Context) override {
    return new RepairWalCollector(source_);
  }
  const char* Name() const override { return "RepairWalCollectorFactory"; }

 private:
  std::string source_;
};

class Repairer {
 public:
  Repairer(const std::string& dbname, const DBOptions& db_options,
           const std::vector<ColumnFamilyDescriptor>& column_families,
           const ColumnFamilyOptions& default_cf_opts,
           const ColumnFamilyOptions& unknown_cf_opts, bool create_unknown_cfs)
      : dbname_(dbname),
        db_session_id_(DBImpl::GenerateDbSessionId(db_options.env)),
        staging_dir_(dbname_ + "/repair-" + db_session_id_),
        env_(db_options.env),
        file_options_(),
        db_options_(RepairOptions(dbname_, db_options)),
        immutable_db_options_(ImmutableDBOptions(db_options_)),
        default_cf_opts_(SanitizeCfOptions(immutable_db_options_,
                                           /*read_only*/ false,
                                           default_cf_opts)),
        default_iopts_(
            ImmutableOptions(immutable_db_options_, default_cf_opts_)),
        unknown_cf_opts_(SanitizeCfOptions(immutable_db_options_,
                                           /*read_only*/ false,
                                           unknown_cf_opts)),
        create_unknown_cfs_(create_unknown_cfs),
        raw_table_cache_(NewLRUCache(10, db_options_.table_cache_numshardbits)),
        wb_(db_options_.db_write_buffer_size),
        wc_(db_options_.delayed_write_rate),
        vset_(std::make_unique<VersionSet>(
            staging_dir_, &immutable_db_options_, MutableDBOptions{db_options_},
            file_options_, raw_table_cache_.get(), &wb_, &wc_,
            /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
            /*db_id=*/"", db_session_id_, db_options.daily_offpeak_time_utc,
            /*error_handler=*/nullptr, /*read_only=*/false)),
        next_file_number_(1),
        db_lock_(nullptr),
        closed_(false) {
    for (const auto& cfd : column_families) {
      cf_name_to_opts_[cfd.name] = cfd.options;
    }
  }

  // No copying allowed
  Repairer(const Repairer&) = delete;
  Repairer& operator=(const Repairer&) = delete;
  Repairer(Repairer&&) = delete;
  Repairer& operator=(Repairer&&) = delete;

  const ColumnFamilyOptions* GetColumnFamilyOptions(
      const std::string& cf_name) {
    if (cf_name_to_opts_.find(cf_name) == cf_name_to_opts_.end()) {
      if (create_unknown_cfs_) {
        return &unknown_cf_opts_;
      }
      return nullptr;
    }
    return &cf_name_to_opts_[cf_name];
  }

  // Adds a column family to the VersionSet with cf_options_ and updates
  // manifest.
  Status AddColumnFamily(const std::string& cf_name, uint32_t cf_id) {
    // TODO: plumb Env::IOActivity, Env::IOPriority;
    const ReadOptions read_options;
    const WriteOptions write_options;

    const auto* cf_opts = GetColumnFamilyOptions(cf_name);
    if (cf_opts == nullptr) {
      return Status::Corruption("Encountered unknown column family with name=" +
                                cf_name + ", id=" + std::to_string(cf_id));
    }
    Options opts(db_options_, *cf_opts);

    VersionEdit edit;
    edit.SetComparatorName(opts.comparator->Name());
    edit.SetPersistUserDefinedTimestamps(opts.persist_user_defined_timestamps);
    edit.SetLogNumber(0);
    edit.SetColumnFamily(cf_id);
    ColumnFamilyData* cfd;
    cfd = nullptr;
    edit.AddColumnFamily(cf_name);

    mutex_.Lock();
    std::unique_ptr<FSDirectory> db_dir;
    Status status = env_->GetFileSystem()->NewDirectory(
        staging_dir_, IOOptions(), &db_dir, nullptr);
    if (status.ok()) {
      status = vset_->LogAndApply(cfd, read_options, write_options, &edit,
                                  &mutex_, db_dir.get(),
                                  false /* new_descriptor_log */, cf_opts);
    }
    mutex_.Unlock();
    return status;
  }

  Status Close() {
    Status s = Status::OK();
    if (!closed_) {
      if (db_lock_ != nullptr) {
        s = env_->UnlockFile(db_lock_);
        db_lock_ = nullptr;
      }
      closed_ = true;
    }
    return s;
  }

  ~Repairer() {
    vset_.reset();
    if (!publication_attempted_) {
      if (!destination_manifest_.empty()) {
        const Status status = env_->DeleteFile(destination_manifest_);
        if (!status.ok() && !IsMissingRepairMetadata(status)) {
          ROCKS_LOG_WARN(db_options_.info_log,
                         "Cannot remove uncommitted repair MANIFEST %s: %s",
                         destination_manifest_.c_str(),
                         status.ToString().c_str());
        } else {
          std::unique_ptr<FSDirectory> directory;
          Status synced = env_->GetFileSystem()->NewDirectory(
              dbname_, IOOptions(), &directory, nullptr);
          if (synced.ok()) {
            synced = directory->Fsync(IOOptions(), nullptr);
          }
          if (!synced.ok()) {
            ROCKS_LOG_WARN(db_options_.info_log,
                           "Cannot sync discarded repair MANIFEST %s: %s",
                           destination_manifest_.c_str(),
                           synced.ToString().c_str());
          }
        }
      }
      for (const std::string& path : generated_tables_) {
        const Status status = env_->DeleteFile(path);
        if (!status.ok() && !status.IsNotFound()) {
          ROCKS_LOG_WARN(db_options_.info_log,
                         "Cannot remove uncommitted repair table %s: %s",
                         path.c_str(), status.ToString().c_str());
        }
      }
      CleanupRepairBackups();
    }
    CleanupStagingDirectory();
    Close().PermitUncheckedError();
  }

  Status Run() {
    bool initialize_identity = false;
    Status status = env_->LockFile(LockFileName(dbname_), &db_lock_);
    if (!status.ok()) {
      return status;
    }
    status = FindFiles();
    if (status.ok()) {
      const Status identity =
          ReadFileToString(env_, IdentityFileName(dbname_), &wal_namespace_);
      if (!identity.ok() && !identity.IsNotFound()) {
        status = identity;
      } else if (identity.ok() && !wal_namespace_.empty()) {
        if (wal_namespace_.back() == '\n') {
          wal_namespace_.pop_back();
        }
        if (!wal_namespace_.empty()) {
          owned_db_ids_.insert(wal_namespace_);
        }
      }
    }
    initialize_identity = wal_namespace_.empty();
    if (status.ok()) {
      status = CheckSourcePriorityRequirement();
    }
    if (status.ok() && wal_namespace_.empty()) {
      wal_namespace_ = owned_db_ids_.empty() ? env_->GenerateUniqueId()
                                             : *owned_db_ids_.begin();
      owned_db_ids_.insert(wal_namespace_);
    }
    if (status.ok() && initialize_identity) {
      status = SetIdentityFile(WriteOptions(), env_, dbname_,
                               db_options_.metadata_write_temperature,
                               wal_namespace_);
    }
    if (status.ok()) {
      status = env_->CreateDir(staging_dir_);
      staging_created_ = status.ok();
    }
    if (status.ok()) {
      // Only staging metadata is writable until every recovered CF is ready.
      DBImpl db_impl(db_options_, staging_dir_);
      status = db_impl.NewDB(/*new_filenames=*/nullptr, wal_namespace_);
    }

    if (status.ok()) {
      // Recover using the fresh manifest created by NewDB()
      status =
          vset_->Recover({{kDefaultColumnFamilyName, default_cf_opts_}}, false);
    }
    if (status.ok()) {
      // Need to scan existing SST files first so the column families are
      // created before we process WAL files
      status = ExtractMetaData(/*tables_built_from_wals=*/false);

      // ExtractMetaData() uses table_fds_ to know which SST files' metadata to
      // extract -- we need to clear it here since metadata for existing SST
      // files has been extracted already
      table_fds_.clear();
      if (status.ok()) {
        status = ConvertLogFilesToTables();
      }
      if (status.ok()) {
        status = ExtractMetaData(/*tables_built_from_wals=*/true);
        if (status.ok()) {
          status = AddTables();
        }
      }
    }
    if (status.ok()) {
      status = PublishManifest();
    }
    if (status.ok()) {
      uint64_t bytes = 0;
      size_t recovered_files = 0;
      for (size_t i = 0; i < tables_.size(); i++) {
        if (!tables_[i].excluded) {
          bytes += tables_[i].meta.fd.GetFileSize();
          ++recovered_files;
        }
      }
      ROCKS_LOG_WARN(db_options_.info_log,
                     "**** Repaired rocksdb %s; "
                     "recovered %" ROCKSDB_PRIszt " files; %" PRIu64
                     " bytes. "
                     "Some data may have been lost. "
                     "****",
                     dbname_.c_str(), recovered_files, bytes);
    }
    return status;
  }

 private:
  struct TableInfo {
    FileMetaData meta;
    std::string file_path;
    uint32_t column_family_id = 0;
    std::string column_family_name;
    std::string wal_fingerprint;
    bool malformed_keys = false;
    bool excluded = false;
  };

  std::string const dbname_;
  std::string db_session_id_;
  const std::string staging_dir_;
  Env* const env_;
  const FileOptions file_options_;
  const DBOptions db_options_;
  const ImmutableDBOptions immutable_db_options_;
  const ColumnFamilyOptions default_cf_opts_;
  const ImmutableOptions default_iopts_;
  const ColumnFamilyOptions unknown_cf_opts_;
  const bool create_unknown_cfs_;
  std::shared_ptr<Cache> raw_table_cache_;
  WriteBufferManager wb_;
  WriteController wc_;
  std::unique_ptr<VersionSet> vset_;
  std::unordered_map<std::string, ColumnFamilyOptions> cf_name_to_opts_;
  InstrumentedMutex mutex_;

  std::vector<std::string> manifests_;
  std::vector<FileDescriptor> table_fds_;
  // WAL identity is its number plus the actual path discovered on disk.
  std::vector<std::pair<uint64_t, std::string>> logs_;
  std::map<uint64_t, std::string> converted_wal_fingerprints_;
  std::vector<TableInfo> tables_;
  uint64_t next_file_number_;
  // Lock over the persistent DB state. Non-nullptr iff successfully
  // acquired.
  FileLock* db_lock_;
  bool closed_;
  bool staging_created_ = false;
  bool publication_attempted_ = false;
  std::vector<std::string> files_to_archive_;
  struct BackupDirectory {
    std::string path;
    bool created = false;
  };
  std::map<std::string, BackupDirectory> backup_directories_;
  std::set<std::string> backup_sources_;
  std::vector<std::pair<std::string, std::string>> repair_backups_;
  std::vector<std::string> generated_tables_;
  using RepairWalInputs =
      std::map<std::pair<uint32_t, uint64_t>, std::vector<size_t>>;
  RepairWalInputs repair_wal_inputs_;
  std::string wal_namespace_;
  std::set<std::string> owned_db_ids_;
  SequenceNumber max_recovered_sequence_ = 0;
  std::set<std::string> generated_directories_;
  std::string destination_manifest_;

  Status CheckSourcePriorityRequirement() {
    for (const std::string& manifest : manifests_) {
      const std::string path = dbname_ + "/" + manifest;
      std::unique_ptr<FSSequentialFile> file;
      Status status = env_->GetFileSystem()->NewSequentialFile(
          path, file_options_, &file, nullptr);
      if (!status.ok()) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Cannot read MANIFEST %s during repair: %s",
                       path.c_str(), status.ToString().c_str());
        if (!status.IsCorruption() && !IsMissingRepairMetadata(status)) {
          return status;
        }
        continue;
      }
      std::unique_ptr<SequentialFileReader> reader_file =
          std::make_unique<SequentialFileReader>(std::move(file), path);
      RepairManifestReporter reporter(status);
      log::Reader reader(db_options_.info_log, std::move(reader_file),
                         &reporter, /*checksum=*/true, /*log_num=*/0);
      Slice record;
      std::string scratch;
      while (reader.ReadRecord(&record, &scratch,
                               WALRecoveryMode::kSkipAnyCorruptedRecords)) {
        VersionEdit edit;
        const Status decoded = edit.DecodeFrom(record);
        if (decoded.ok() && edit.HasDbId() && !edit.GetDbId().empty()) {
          owned_db_ids_.insert(edit.GetDbId());
        }
        if (decoded.ok() && edit.RequiresSourcePriorityForEqualSequences()) {
          if (!status.ok()) {
            ROCKS_LOG_WARN(db_options_.info_log,
                           "Cannot read MANIFEST %s during repair: %s",
                           path.c_str(), status.ToString().c_str());
          }
          return Status::NotSupported(
              "RepairDB cannot reconstruct required source-priority ordering "
              "from SST files; MANIFEST: " +
              path);
        }
        if (!decoded.ok()) {
          ROCKS_LOG_WARN(db_options_.info_log,
                         "Cannot decode MANIFEST %s during repair: %s",
                         path.c_str(), decoded.ToString().c_str());
          if (!decoded.IsCorruption()) {
            return decoded;
          }
        }
      }
      if (!status.ok()) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Cannot read MANIFEST %s during repair: %s",
                       path.c_str(), status.ToString().c_str());
        if (!status.IsCorruption() && !IsMissingRepairMetadata(status)) {
          return status;
        }
      }
    }
    return Status::OK();
  }

  Status FindFiles() {
    std::vector<std::string> filenames;
    bool found_file = false;
    std::vector<std::string> to_search_paths;

    to_search_paths.reserve(db_options_.db_paths.size() + 1);
    for (size_t path_id = 0; path_id < db_options_.db_paths.size(); path_id++) {
      to_search_paths.push_back(db_options_.db_paths[path_id].path);
    }

    // search wal_dir if user uses a customize wal_dir
    bool same = immutable_db_options_.IsWalDirSameAsDBPath(dbname_);
    if (!same) {
      to_search_paths.push_back(immutable_db_options_.wal_dir);
    }
    if (std::find(to_search_paths.begin(), to_search_paths.end(), dbname_) ==
        to_search_paths.end()) {
      to_search_paths.push_back(dbname_);
    }

    for (size_t path_id = 0; path_id < to_search_paths.size(); path_id++) {
      ROCKS_LOG_INFO(db_options_.info_log, "Searching path %s\n",
                     to_search_paths[path_id].c_str());
      Status status = env_->GetChildren(to_search_paths[path_id], &filenames);
      if (!status.ok()) {
        return status;
      }
      if (!filenames.empty()) {
        found_file = true;
      }

      uint64_t number;
      FileType type;
      for (size_t i = 0; i < filenames.size(); i++) {
        if (ParseFileName(filenames[i], &number, &type)) {
          if (number + 1 > next_file_number_) {
            next_file_number_ = number + 1;
          }
          if (type == kDescriptorFile) {
            if (to_search_paths[path_id] == dbname_) {
              manifests_.push_back(filenames[i]);
            }
          } else {
            if (type == kWalFile) {
              logs_.emplace_back(number,
                                 to_search_paths[path_id] + "/" + filenames[i]);
            } else if (type == kTableFile &&
                       path_id < db_options_.db_paths.size()) {
              table_fds_.emplace_back(number, static_cast<uint32_t>(path_id),
                                      0);
            } else {
              // Ignore other files
            }
          }
        }
      }
    }
    if (!found_file) {
      return Status::Corruption(dbname_, "repair found no files");
    }
    std::string current;
    const Status current_status =
        ReadFileToString(env_, CurrentFileName(dbname_), &current);
    if (current_status.ok()) {
      if (!current.empty() && current.back() == '\n') {
        current.pop_back();
      }
      uint64_t number;
      FileType type;
      if (ParseFileName(current, &number, &type) && type == kDescriptorFile) {
        if (number + 1 == 0) {
          return Status::Corruption("CURRENT exhausts repair file numbers");
        }
        next_file_number_ = std::max(next_file_number_, number + 1);
      }
    } else if (!IsMissingRepairMetadata(current_status) &&
               !current_status.IsCorruption()) {
      return current_status;
    }
    // Aliased data/metadata paths must not replay the same WAL more than once.
    std::sort(logs_.begin(), logs_.end());
    logs_.erase(std::unique(logs_.begin(), logs_.end()), logs_.end());
    return Status::OK();
  }

  Status ConvertLogFilesToTables() {
    for (const auto& [number, path] : logs_) {
      Status status = ConvertLogToTable(path, number);
      if (!status.ok()) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Log #%" PRIu64 ": conversion failed: %s", number,
                       status.ToString().c_str());
        return status;
      }
      QueueFileForArchive(path);
    }
    return Status::OK();
  }

  Status ConvertLogToTable(const std::string& logname, uint64_t log) {
    struct LogReporter : public log::Reader::Reporter {
      Env* env = nullptr;
      std::shared_ptr<Logger> info_log;
      uint64_t lognum = 0;
      Status* read_status = nullptr;
      void Corruption(size_t bytes, const Status& s,
                      uint64_t log_number = kMaxSequenceNumber) override {
        // We print error messages for corruption, but continue repairing.
        ROCKS_LOG_ERROR(info_log, "Log #%" PRIu64 ": dropping %d bytes; %s",
                        log_number == kMaxSequenceNumber ? lognum : log_number,
                        static_cast<int>(bytes), s.ToString().c_str());
        if (!s.IsCorruption() && read_status->ok()) {
          *read_status = s;
        }
      }
    };

    // Open the log file
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<SequentialFileReader> lfile_reader;
    Status status = SequentialFileReader::Create(
        fs, logname, fs->OptimizeForLogRead(file_options_), &lfile_reader,
        nullptr /* dbg */, nullptr /* rate limiter */);
    if (!status.ok()) {
      return status;
    }
    uint64_t log_size = 0;
    status = env_->GetFileSize(logname, &log_size);
    if (!status.ok()) {
      return status;
    }

    // Create the log reader.
    LogReporter reporter;
    reporter.env = env_;
    reporter.info_log = db_options_.info_log;
    reporter.lognum = log;
    reporter.read_status = &status;
    // We intentionally make log::Reader do checksumming so that
    // corruptions cause entire commits to be skipped instead of
    // propagating bad information (like overly large sequence
    // numbers).
    log::Reader reader(db_options_.info_log, std::move(lfile_reader), &reporter,
                       true /*enable checksum*/, log);

    // Initialize per-column family memtables
    for (auto* cfd : *vset_->GetColumnFamilySet()) {
      cfd->CreateNewMemtable(kMaxSequenceNumber);
    }
    std::unique_ptr<RepairColumnFamilyMemTables> cf_mems =
        std::make_unique<RepairColumnFamilyMemTables>(
            vset_->GetColumnFamilySet());

    // Read all the records and add to a memtable
    const UnorderedMap<uint32_t, size_t>& running_ts_sz =
        vset_->GetRunningColumnFamiliesTimestampSize();
    std::string scratch;
    Slice record;
    WriteBatch batch;

    int counter = 0;
    uint32_t checksum = 0;
    while (reader.ReadRecord(&record, &scratch)) {
      checksum = crc32c::Extend(checksum, record.data(), record.size());
      if (record.size() < WriteBatchInternal::kHeader) {
        reporter.Corruption(record.size(),
                            Status::Corruption("log record too small"));
        continue;
      }
      Status record_status = WriteBatchInternal::SetContents(&batch, record);
      if (record_status.ok()) {
        const UnorderedMap<uint32_t, size_t>& record_ts_sz =
            reader.GetRecordedTimestampSize();
        // Use same value for `seq_per_batch` and `batch_per_txn` as
        // WriteBatchInternal::InsertInto does below.
        record_status = HandleWriteBatchTimestampSizeDifference(
            &batch, running_ts_sz, record_ts_sz,
            TimestampSizeConsistencyMode::kVerifyConsistency,
            /* seq_per_batch */ false, /* batch_per_txn */ true);
        if (record_status.ok()) {
          record_status = WriteBatchInternal::InsertInto(
              &batch, cf_mems.get(), nullptr, nullptr,
              /*ignore_missing_column_families=*/true);
          if (!record_status.ok()) {
            return record_status;
          }
        }
      }
      if (record_status.ok()) {
        const uint32_t entries = WriteBatchInternal::Count(&batch);
        if (entries > 0) {
          max_recovered_sequence_ =
              std::max(max_recovered_sequence_,
                       WriteBatchInternal::Sequence(&batch) + entries - 1);
        }
        counter += WriteBatchInternal::Count(&batch);
      } else {
        return record_status;
      }
    }

    if (!status.ok()) {
      return status;
    }
    if (cf_mems->skipped_references() != 0) {
      ROCKS_LOG_WARN(db_options_.info_log,
                     "Log #%" PRIu64 ": skipped %" PRIu64
                     " references to unrecovered column families",
                     log, cf_mems->skipped_references());
    }
    std::string wal_source;
    PutFixed64(&wal_source, log);
    PutFixed64(&wal_source, log_size);
    PutFixed32(&wal_source, checksum);
    const auto& [converted, first] =
        converted_wal_fingerprints_.try_emplace(log, wal_source);
    if (!first) {
      if (converted->second != wal_source) {
        return Status::NotSupported(
            "RepairDB found conflicting WALs with the same number");
      }
      return Status::OK();
    }
    for (auto* cfd : *vset_->GetColumnFamilySet()) {
      // Do not record a version edit for this conversion to a Table
      // since ExtractMetaData() will also generate edits.
      MemTable* mem = cfd->mem();
      const RepairWalInputs::const_iterator prior =
          repair_wal_inputs_.find({cfd->GetID(), log});
      if (prior != repair_wal_inputs_.end()) {
        for (size_t index : prior->second) {
          TableInfo& input = tables_[index];
          if (input.wal_fingerprint != wal_source) {
            return Status::NotSupported(
                "WAL changed since an earlier repair output");
          }
          input.excluded = true;
          QueueFileForArchive(input.file_path);
        }
      }
      if (mem->IsEmpty()) {
        continue;
      }

      FileMetaData meta;
      meta.fd = FileDescriptor(next_file_number_++, 0, 0);
      // TODO: plumb Env::IOActivity, Env::IOPriority
      ReadOptions ro;
      ro.total_order_seek = true;
      Arena arena;
      ScopedArenaPtr<InternalIterator> iter(
          mem->NewIterator(ro, /*seqno_to_time_mapping=*/nullptr, &arena,
                           /*prefix_extractor=*/nullptr, /*for_flush=*/true));
      int64_t _current_time = 0;
      immutable_db_options_.clock->GetCurrentTime(&_current_time)
          .PermitUncheckedError();  // ignore error
      const uint64_t current_time = static_cast<uint64_t>(_current_time);
      meta.file_creation_time = current_time;
      SnapshotChecker* snapshot_checker = DisableGCSnapshotChecker::Instance();

      auto write_hint = cfd->current()->storage_info()->CalculateSSTWriteHint(
          /*level=*/0, db_options_.calculate_sst_write_lifetime_hint_set);

      std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
          range_del_iters;
      auto range_del_iter = mem->NewRangeTombstoneIterator(
          ro, kMaxSequenceNumber, false /* immutable_memtable */);
      if (range_del_iter != nullptr) {
        range_del_iters.emplace_back(range_del_iter);
      }

      IOStatus io_s;
      CompressionOptions default_compression;
      // TODO: plumb Env::IOActivity, Env::IOPriority
      const ReadOptions read_options;
      const WriteOptions write_option(Env::IO_HIGH);
      ImmutableCFOptions recovery_options = cfd->ioptions();
      recovery_options.table_properties_collector_factories.push_back(
          std::make_shared<RepairWalCollectorFactory>([&]() {
            std::string namespaced;
            PutLengthPrefixedSlice(&namespaced, wal_namespace_);
            namespaced.append(wal_source);
            return namespaced;
          }()));
      InternalTblPropCollFactories recovery_collectors;
      GetInternalTblPropCollFactory(recovery_options, &recovery_collectors);
      TableBuilderOptions tboptions(
          cfd->ioptions(), cfd->GetLatestMutableCFOptions(), read_options,
          write_option, cfd->internal_comparator(), &recovery_collectors,
          kNoCompression, default_compression, cfd->GetID(), cfd->GetName(),
          -1 /* level */, current_time /* newest_key_time */,
          false /* is_bottommost */, TableFileCreationReason::kRecovery,
          0 /* oldest_key_time */, "DB Repairer" /* db_id */, db_session_id_,
          0 /*target_file_size*/, meta.fd.GetNumber(),
          kMaxSequenceNumber /*last_level_inclusive_max_seqno_threshold*/,
          dbname_ /*db_name*/);

      SeqnoToTimeMapping empty_seqno_to_time_mapping;
      generated_tables_.push_back(TableFileName(
          cfd->ioptions().cf_paths, meta.fd.GetNumber(), meta.fd.GetPathId()));
      generated_directories_.insert(cfd->ioptions().cf_paths[0].path);
      status = BuildTable(
          dbname_, /* versions */ nullptr, immutable_db_options_, tboptions,
          file_options_, cfd->table_cache(), iter.get(),
          std::move(range_del_iters), &meta, nullptr /* blob_file_additions */,
          {}, kMaxSequenceNumber, kMaxSequenceNumber, kMaxSequenceNumber,
          snapshot_checker, false /* paranoid_file_checks*/,
          nullptr /* internal_stats */, &io_s, nullptr /*IOTracer*/,
          BlobFileCreationReason::kRecovery,
          nullptr /* seqno_to_time_mapping */, nullptr /* event_logger */,
          0 /* job_id */, nullptr /* table_properties */, write_hint);
      // BuildTable() folds I/O failures into its Status, but it can return
      // early (for example, on an invalid compaction filter declaration)
      // before reading `io_s`.
      io_s.PermitUncheckedError();
      ROCKS_LOG_INFO(db_options_.info_log,
                     "Log #%" PRIu64 ": %d ops saved to Table #%" PRIu64 " %s",
                     log, counter, meta.fd.GetNumber(),
                     status.ToString().c_str());
      if (status.ok()) {
        if (meta.fd.GetFileSize() > 0) {
          table_fds_.push_back(meta.fd);
        }
      } else {
        break;
      }
    }
    return status;
  }

  // `tables_built_from_wals`: whether table_fds_ are tables this repair built
  // from WAL files, rather than tables that existed before the repair.
  Status ExtractMetaData(bool tables_built_from_wals) {
    for (size_t i = 0; i < table_fds_.size(); i++) {
      TableInfo t;
      t.meta.fd = table_fds_[i];
      if (tables_built_from_wals) {
        TEST_SYNC_POINT("Repairer::BeforeGeneratedTableScan");
      }
      Status status = ScanTable(&t);
      if (tables_built_from_wals && t.malformed_keys && status.ok()) {
        status = Status::Corruption("Repair generated an invalid internal key");
      }
      if (!status.ok()) {
        if (tables_built_from_wals || !status.IsCorruption()) {
          return status;
        }
        char file_num_buf[kFormatFileNumberBufSize];
        FormatFileNumber(t.meta.fd.GetNumber(), t.meta.fd.GetPathId(),
                         file_num_buf, sizeof(file_num_buf));
        ROCKS_LOG_WARN(db_options_.info_log, "Table #%s: ignoring %s",
                       file_num_buf, status.ToString().c_str());
        QueueFileForArchive(t.file_path);
      } else {
        if (t.wal_fingerprint.size() == kRepairWalFingerprintSize) {
          repair_wal_inputs_[{t.column_family_id,
                              DecodeFixed64(t.wal_fingerprint.data())}]
              .push_back(tables_.size());
        }
        // The MANIFEST being rebuilt held the ownership start time and origin
        // of tables that existed before the repair, so those are unknown.
        t.meta.data_file_provenance = kProvenanceRecordedByRepair;
        if (tables_built_from_wals) {
          t.meta.data_file_provenance |=
              DataFileProvenanceForOrigin(DataFileProvenance::Origin::kFlush);
          t.meta.db_ownership_start_time = t.meta.file_creation_time;
        }
        tables_.push_back(t);
      }
    }
    return Status::OK();
  }

  Status ScanTable(TableInfo* t) {
    std::string fname = TableFileName(
        db_options_.db_paths, t->meta.fd.GetNumber(), t->meta.fd.GetPathId());
    int counter = 0;
    uint64_t file_size = 0;
    Status status = env_->GetFileSize(fname, &file_size);
    if (IsMissingRepairMetadata(status)) {
      fname = Rocks2LevelTableFileName(fname);
      status = env_->GetFileSize(fname, &file_size);
    }
    t->file_path = fname;
    t->meta.fd = FileDescriptor(t->meta.fd.GetNumber(), t->meta.fd.GetPathId(),
                                file_size);
    std::unique_ptr<TableProperties> props;
    if (status.ok()) {
      // TODO: plumb Env::IOActivity, Env::IOPriority
      const ReadOptions read_options;
      std::unique_ptr<RandomAccessFileReader> file;
      status = RandomAccessFileReader::Create(env_->GetFileSystem(), fname,
                                              file_options_, &file, nullptr);
      if (status.ok()) {
        status =
            ReadTableProperties(file.get(), file_size, /*table_magic_number=*/0,
                                default_iopts_, read_options, &props);
      }
    }
    if (status.ok()) {
      auto s =
          GetSstInternalUniqueId(props->db_id, props->db_session_id,
                                 props->orig_file_number, &t->meta.unique_id);
      if (!s.ok()) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Table #%" PRIu64
                       ": unable to get unique id, default to Unknown.",
                       t->meta.fd.GetNumber());
      }
      t->column_family_id = static_cast<uint32_t>(props->column_family_id);
      const UserCollectedProperties::const_iterator source =
          props->user_collected_properties.find(kRepairWalSource);
      if (source != props->user_collected_properties.end()) {
        Slice encoded(source->second);
        Slice owner;
        if (GetLengthPrefixedSlice(&encoded, &owner) &&
            encoded.size() == kRepairWalFingerprintSize &&
            owned_db_ids_.count(owner.ToString()) != 0) {
          t->wal_fingerprint = encoded.ToString();
        }
      }
      if (t->column_family_id ==
          TablePropertiesCollectorFactory::Context::kUnknownColumnFamily) {
        ROCKS_LOG_WARN(
            db_options_.info_log,
            "Table #%" PRIu64
            ": column family unknown (probably due to legacy format); "
            "adding to default column family id 0.",
            t->meta.fd.GetNumber());
        t->column_family_id = 0;
      }

      if (vset_->GetColumnFamilySet()->GetColumnFamily(t->column_family_id) ==
          nullptr) {
        status =
            AddColumnFamily(props->column_family_name, t->column_family_id);
      }
      t->meta.oldest_ancestor_time = props->oldest_ancestor_time;
      t->meta.file_creation_time = props->file_creation_time;
      t->meta.user_defined_timestamps_persisted =
          static_cast<bool>(props->user_defined_timestamps_persisted);
    }
    if (status.ok()) {
      uint64_t tail_size = FileMetaData::CalculateTailSize(file_size, *props);
      t->meta.tail_size = tail_size;
    }
    ColumnFamilyData* cfd = nullptr;
    if (status.ok()) {
      cfd = vset_->GetColumnFamilySet()->GetColumnFamily(t->column_family_id);
      if (cfd->GetName() != props->column_family_name) {
        ROCKS_LOG_ERROR(
            db_options_.info_log,
            "Table #%" PRIu64
            ": inconsistent column family name '%s'; expected '%s' for column "
            "family id %" PRIu32 ".",
            t->meta.fd.GetNumber(), props->column_family_name.c_str(),
            cfd->GetName().c_str(), t->column_family_id);
        status = Status::Corruption(dbname_, "inconsistent column family name");
      }
    }
    if (status.ok()) {
      // TODO: plumb Env::IOActivity, Env::IOPriority
      ReadOptions ropts;
      ropts.total_order_seek = true;
      InternalIterator* iter = cfd->table_cache()->NewIterator(
          ropts, file_options_, cfd->internal_comparator(), t->meta,
          nullptr /* range_del_agg */, cfd->GetLatestMutableCFOptions(),
          /*table_reader_ptr=*/nullptr, /*file_read_hist=*/nullptr,
          TableReaderCaller::kRepair, /*arena=*/nullptr, /*skip_filters=*/false,
          /*level=*/-1, /*max_file_size_for_l0_meta_pin=*/0,
          /*smallest_compaction_key=*/nullptr,
          /*largest_compaction_key=*/nullptr,
          /*allow_unprepared_value=*/false, /*seek_target=*/nullptr,
          /*prefix_filtered_table=*/nullptr);
      ParsedInternalKey parsed;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        Slice key = iter->key();
        if (!ParseRecoveredKey(key, t->meta.fd.GetNumber(), &parsed)) {
          t->malformed_keys = true;
          continue;
        }

        counter++;

        status = t->meta.UpdateBoundaries(key, iter->value(), parsed.sequence,
                                          parsed.type);
        if (!status.ok()) {
          break;
        }
      }
      if (status.ok() && !iter->status().ok()) {
        status = iter->status();
      }
      delete iter;

      ROCKS_LOG_INFO(db_options_.info_log, "Table #%" PRIu64 ": %d entries %s",
                     t->meta.fd.GetNumber(), counter,
                     status.ToString().c_str());
    }
    if (status.ok()) {
      // XXX/FIXME: This is just basic, naive handling of range tombstones,
      // like call to UpdateBoundariesForRange in builder.cc where we assume
      // an SST file is a full sorted run. This probably needs the extra logic
      // from compaction_job.cc around call to UpdateBoundariesForRange (to
      // handle range tombstones extendingg beyond range of other entries).
      // TODO: plumb Env::IOActivity, Env::IOPriority
      ReadOptions ropts;
      std::unique_ptr<FragmentedRangeTombstoneIterator> r_iter;
      status = cfd->table_cache()->GetRangeTombstoneIterator(
          ropts, cfd->internal_comparator(), t->meta,
          cfd->GetLatestMutableCFOptions(), &r_iter);

      if (r_iter) {
        r_iter->SeekToFirst();

        while (r_iter->Valid()) {
          auto tombstone = r_iter->Tombstone();
          auto kv = tombstone.Serialize();
          t->meta.UpdateBoundariesForRange(
              kv.first, tombstone.SerializeEndKey(), tombstone.seq_,
              cfd->internal_comparator());
          r_iter->Next();
        }
        status = r_iter->status();
      }
    }
    return status;
  }

  bool ParseRecoveredKey(const Slice& key, uint64_t file_number,
                         ParsedInternalKey* parsed) const {
    const Status status =
        ParseInternalKey(key, parsed, db_options_.allow_data_in_errors);
    if (!status.ok()) {
      ROCKS_LOG_ERROR(db_options_.info_log,
                      "Table #%" PRIu64 ": unparsable key - %s", file_number,
                      status.getState());
      return false;
    }
    return true;
  }

  Status CheckTombstonePointTies(ColumnFamilyData* cfd,
                                 const FileMetaData& tombstone_file,
                                 const FileMetaData& point_file,
                                 InternalIterator* points) {
    ReadOptions options;
    options.total_order_seek = true;
    options.fill_cache = false;
    std::unique_ptr<FragmentedRangeTombstoneIterator> ranges;
    Status status = cfd->table_cache()->GetRangeTombstoneIterator(
        options, cfd->internal_comparator(), tombstone_file,
        cfd->GetLatestMutableCFOptions(), &ranges);
    if (!status.ok() || !ranges) {
      return status;
    }
    const auto* comparator = cfd->user_comparator();
    for (ranges->SeekToFirst(); ranges->Valid(); ranges->Next()) {
      const InternalKey start(ranges->start_key(), kMaxSequenceNumber,
                              kValueTypeForSeek);
      points->Seek(start.Encode());
      while (points->Valid()) {
        ParsedInternalKey point;
        if (!ParseRecoveredKey(points->key(), point_file.fd.GetNumber(),
                               &point)) {
          points->Next();
          continue;
        }
        if (comparator->Compare(point.user_key, ranges->end_key()) >= 0) {
          break;
        }
        if (point.sequence == ranges->seq()) {
          return Status::NotSupported(
              "RepairDB cannot reconstruct equal-sequence range-tombstone "
              "precedence across SST files");
        }
        points->Next();
      }
      status = points->status();
      if (!status.ok()) {
        return status;
      }
    }
    return ranges->status();
  }

  std::unique_ptr<InternalIterator> OpenRepairPointIterator(
      ColumnFamilyData* cfd, const FileMetaData& metadata,
      const ReadOptions& options) {
    return std::unique_ptr<InternalIterator>(cfd->table_cache()->NewIterator(
        options, file_options_, cfd->internal_comparator(), metadata, nullptr,
        cfd->GetLatestMutableCFOptions(), nullptr, nullptr,
        TableReaderCaller::kRepair, nullptr, false, -1, 0, nullptr, nullptr,
        false, nullptr, nullptr, nullptr, nullptr, false, nullptr,
        TableCacheOpenOptions()));
  }

  Status PointEntriesRequireSourcePriority(ColumnFamilyData* cfd,
                                           const FileMetaData& first,
                                           const FileMetaData& second,
                                           bool* requires_source_priority) {
    const auto* comparator = cfd->user_comparator();

    ReadOptions options;
    options.total_order_seek = true;
    options.fill_cache = false;
    std::unique_ptr<InternalIterator> a =
        OpenRepairPointIterator(cfd, first, options);
    std::unique_ptr<InternalIterator> b =
        OpenRepairPointIterator(cfd, second, options);
    TEST_SYNC_POINT("Repairer::BeforeTieScan");
    Status status = CheckTombstonePointTies(cfd, first, second, b.get());
    if (status.ok()) {
      status = CheckTombstonePointTies(cfd, second, first, a.get());
    }
    if (!status.ok()) {
      return status;
    }
    const Slice start = comparator->Compare(first.smallest.user_key(),
                                            second.smallest.user_key()) < 0
                            ? second.smallest.user_key()
                            : first.smallest.user_key();
    const InternalKey seek(start, kMaxSequenceNumber, kValueTypeForSeek);
    a->Seek(seek.Encode());
    b->Seek(seek.Encode());
    while (a->Valid() && b->Valid()) {
      ParsedInternalKey first_key;
      ParsedInternalKey second_key;
      if (!ParseRecoveredKey(a->key(), first.fd.GetNumber(), &first_key)) {
        a->Next();
        continue;
      }
      if (!ParseRecoveredKey(b->key(), second.fd.GetNumber(), &second_key)) {
        b->Next();
        continue;
      }
      const int order =
          comparator->Compare(first_key.user_key, second_key.user_key);
      if (order == 0 && first_key.sequence == second_key.sequence) {
        if (first_key.type == kTypeMerge || second_key.type == kTypeMerge) {
          return Status::NotSupported(
              "RepairDB cannot reconstruct duplicate equal-sequence merge "
              "operands");
        }
        if (a->key() != b->key() || a->value() != b->value()) {
          *requires_source_priority = true;
        }
        // WAL replay and obsolete SSTs can duplicate the same entry. Choosing
        // either identical copy does not require a different read policy.
        a->Next();
        b->Next();
        continue;
      }
      if (order < 0 ||
          (order == 0 && first_key.sequence > second_key.sequence)) {
        a->Next();
      } else {
        b->Next();
      }
    }
    status = a->status();
    return status.ok() ? b->status() : status;
  }

  Status RecoveredTablesRequireSourcePriority(
      ColumnFamilyData* cfd, const std::vector<const TableInfo*>& tables,
      bool* required) {
    *required = false;
    std::vector<const TableInfo*> sorted = tables;
    const auto* comparator = cfd->user_comparator();
    std::sort(sorted.begin(), sorted.end(), [&](const auto* a, const auto* b) {
      return comparator->Compare(a->meta.smallest.user_key(),
                                 b->meta.smallest.user_key()) < 0;
    });
    // Only ambiguous, key-overlapping pairs need I/O; at most two readers are
    // pinned, independently of the number of recovered files.
    for (size_t i = 0; i < sorted.size(); ++i) {
      const FileMetaData& first = sorted[i]->meta;
      for (size_t j = i + 1; j < sorted.size(); ++j) {
        const FileMetaData& second = sorted[j]->meta;
        if (comparator->Compare(first.largest.user_key(),
                                second.smallest.user_key()) < 0) {
          break;
        }
        if (first.fd.largest_seqno < second.fd.smallest_seqno ||
            second.fd.largest_seqno < first.fd.smallest_seqno) {
          continue;
        }
        const Status status =
            PointEntriesRequireSourcePriority(cfd, first, second, required);
        if (!status.ok()) {
          return status;
        }
      }
    }
    return Status::OK();
  }

  Status AddTables() {
    // TODO: plumb Env::IOActivity, Env::IOPriority;
    const ReadOptions read_options;
    const WriteOptions write_options;

    std::unordered_map<uint32_t, std::vector<const TableInfo*>> cf_id_to_tables;
    SequenceNumber max_sequence = max_recovered_sequence_;
    for (size_t i = 0; i < tables_.size(); i++) {
      if (!tables_[i].excluded) {
        cf_id_to_tables[tables_[i].column_family_id].push_back(&tables_[i]);
      }
      if (max_sequence < tables_[i].meta.fd.largest_seqno) {
        max_sequence = tables_[i].meta.fd.largest_seqno;
      }
    }
    vset_->SetLastAllocatedSequence(max_sequence);
    vset_->SetLastPublishedSequence(max_sequence);
    vset_->SetLastSequence(max_sequence);

    for (const auto& cf_id_and_tables : cf_id_to_tables) {
      auto* cfd =
          vset_->GetColumnFamilySet()->GetColumnFamily(cf_id_and_tables.first);

      // Recover files' epoch number using dummy VersionStorageInfo
      VersionBuilder dummy_version_builder(
          cfd->current()->version_set()->file_options(), &cfd->ioptions(),
          cfd->table_cache(), cfd->current()->storage_info(),
          cfd->current()->version_set(),
          cfd->GetFileMetadataCacheReservationManager());
      VersionStorageInfo dummy_vstorage(
          &cfd->internal_comparator(), cfd->user_comparator(),
          cfd->NumberLevels(), cfd->ioptions().compaction_style,
          nullptr /* src_vstorage */, cfd->ioptions().force_consistency_checks,
          EpochNumberRequirement::kMightMissing, cfd->ioptions().clock,
          /*bottommost_file_compaction_delay=*/0,
          cfd->current()->version_set()->offpeak_time_option(),
          PeriodicCompactionPhaseParams{});
      Defer release_metadata([&]() {
        for (int level = 0; level < dummy_vstorage.num_levels(); ++level) {
          for (FileMetaData* file : dummy_vstorage.LevelFiles(level)) {
            if (--file->refs == 0) {
              delete file;
            }
          }
        }
      });
      Status s;
      VersionEdit dummy_edit;
      for (const auto* table : cf_id_and_tables.second) {
        // TODO(opt): separate out into multiple levels
        dummy_edit.AddFile(0, table->meta);
      }
      s = dummy_version_builder.Apply(&dummy_edit);
      if (s.ok()) {
        s = dummy_version_builder.SaveTo(&dummy_vstorage);
      }
      if (s.ok()) {
        bool required = false;
        s = RecoveredTablesRequireSourcePriority(cfd, cf_id_and_tables.second,
                                                 &required);
        if (s.ok() && required) {
          dummy_vstorage.SetRequiresSourcePriorityForEqualSequences(true);
          dummy_vstorage.UpdateSequenceRunPolicies();
        }
        if (s.ok()) {
          dummy_vstorage.RecoverEpochNumbers(cfd);
        }
      }
      if (s.ok()) {
        // Record changes from this repair in VersionEdit, including files with
        // recovered epoch numbers
        VersionEdit edit;
        if (dummy_vstorage.RequiresSourcePriorityForEqualSequences()) {
          edit.RequireSourcePriorityForEqualSequences();
        }
        edit.SetComparatorName(cfd->user_comparator()->Name());
        edit.SetPersistUserDefinedTimestamps(
            cfd->ioptions().persist_user_defined_timestamps);
        edit.SetLogNumber(0);
        edit.SetNextFile(next_file_number_);
        edit.SetColumnFamily(cfd->GetID());
        for (int level = 0; level < dummy_vstorage.num_levels(); ++level) {
          for (FileMetaData* file_meta : dummy_vstorage.LevelFiles(level)) {
            edit.AddFile(level, *file_meta);
          }
        }

        // Persist record of changes
        assert(next_file_number_ > 0);
        vset_->MarkFileNumberUsed(next_file_number_ - 1);
        mutex_.Lock();
        std::unique_ptr<FSDirectory> db_dir;
        s = env_->GetFileSystem()->NewDirectory(staging_dir_, IOOptions(),
                                                &db_dir, nullptr);
        if (s.ok()) {
          s = vset_->LogAndApply(cfd, read_options, write_options, &edit,
                                 &mutex_, db_dir.get(),
                                 false /* new_descriptor_log */);
        }
        mutex_.Unlock();
      }
      if (!s.ok()) {
        return s;
      }
      TEST_SYNC_POINT_CALLBACK("Repairer::AfterColumnFamilyStaged", cfd);
    }
    return Status::OK();
  }

  void QueueFileForArchive(const std::string& fname) {
    files_to_archive_.push_back(fname);
  }

  Status ValidateManifest(const std::string& path) {
    std::unique_ptr<SequentialFileReader> file;
    Status status = SequentialFileReader::Create(
        env_->GetFileSystem(), path, file_options_, &file, nullptr, nullptr);
    if (!status.ok()) {
      return status;
    }
    RepairManifestReporter reporter(status);
    log::Reader reader(db_options_.info_log, std::move(file), &reporter,
                       /*checksum=*/true, /*log_num=*/0);
    Slice record;
    std::string scratch;
    bool has_record = false;
    while (reader.ReadRecord(&record, &scratch,
                             WALRecoveryMode::kAbsoluteConsistency)) {
      if (!status.ok()) {
        return status;
      }
      VersionEdit edit;
      const Status decoded = edit.DecodeFrom(record);
      if (!decoded.ok()) {
        return decoded;
      }
      has_record = true;
    }
    if (!status.ok()) {
      return status;
    }
    return has_record ? Status::OK()
                      : Status::Corruption("Repair produced an empty MANIFEST");
  }

  void DiscardUnpublishedManifest(FSDirectory* directory,
                                  uint64_t descriptor_number) {
    std::string current;
    const Status observed =
        ReadFileToString(env_, CurrentFileName(dbname_), &current);
    bool unpublished = IsMissingRepairMetadata(observed);
    if (observed.ok() && !current.empty() && current.back() == '\n') {
      current.pop_back();
      uint64_t current_number;
      FileType type;
      unpublished = ParseFileName(current, &current_number, &type) &&
                    type == kDescriptorFile &&
                    current_number != descriptor_number;
    }
    if (!unpublished) {
      return;
    }
    // Persist CURRENT's non-reference before removing any candidate files.
    Status status = directory->Fsync(IOOptions(), nullptr);
    if (status.ok()) {
      status = env_->DeleteFile(destination_manifest_);
      if (IsMissingRepairMetadata(status)) {
        status = Status::OK();
      }
      if (status.ok()) {
        status = directory->Fsync(IOOptions(), nullptr);
      }
    }
    if (!status.ok()) {
      ROCKS_LOG_WARN(
          db_options_.info_log,
          "Cannot durably discard unpublished repair MANIFEST %s: %s",
          destination_manifest_.c_str(), status.ToString().c_str());
      return;
    }
    destination_manifest_.clear();
    publication_attempted_ = false;
  }

  Status BackupRepairInput(const std::string& source) {
    if (!backup_sources_.insert(source).second) {
      return Status::OK();
    }
    const size_t slash = source.find_last_of('/');
    const std::string parent = slash == std::string::npos
                                   ? "."
                                   : source.substr(0, slash == 0 ? 1 : slash);
    const std::string lost = parent + "/lost";
    const std::string attempt = lost + "/repair-" + db_session_id_ + "-" +
                                std::to_string(backup_directories_.size());
    const auto& [it, inserted] = backup_directories_.try_emplace(
        parent, BackupDirectory{attempt, false});
    if (inserted) {
      Status status = env_->CreateDirIfMissing(lost);
      if (status.ok()) {
        status = env_->CreateDir(it->second.path);
      }
      if (!status.ok()) {
        return status;
      }
      it->second.created = true;
    }
    const std::string backup =
        it->second.path + "/" +
        source.substr(slash == std::string::npos ? 0 : slash + 1);
    repair_backups_.emplace_back(source, backup);
    const std::shared_ptr<FileSystem>& fs = env_->GetFileSystem();
    Status status = fs->LinkFile(source, backup, IOOptions(), nullptr);
    const bool link_failed = !status.ok();
    if (status.ok()) {
      status = fs->SyncFile(backup, file_options_, IOOptions(),
                            /*use_fsync=*/true, nullptr);
    }
    if (link_failed || status.IsNotSupported()) {
      // CopyFile must never truncate a link to the original inode.
      const Status removed = env_->DeleteFile(backup);
      if (!removed.ok() && !IsMissingRepairMetadata(removed)) {
        return removed;
      }
      status = CopyFile(fs, source, Temperature::kUnknown, backup,
                        Temperature::kUnknown, /*size=*/0, /*use_fsync=*/true,
                        /*io_tracer=*/nullptr);
    }
    return status;
  }

  Status PrepareRepairBackups() {
    try {
      for (const std::string& manifest : manifests_) {
        const Status status = BackupRepairInput(dbname_ + "/" + manifest);
        if (!status.ok()) {
          return status;
        }
      }
      for (const std::string& file : files_to_archive_) {
        const Status status = BackupRepairInput(file);
        if (!status.ok()) {
          return status;
        }
      }
      for (const auto& [parent, backup] : backup_directories_) {
        for (const std::string& path :
             {backup.path, parent + "/lost", parent}) {
          std::unique_ptr<FSDirectory> directory;
          Status status = env_->GetFileSystem()->NewDirectory(
              path, IOOptions(), &directory, nullptr);
          if (status.ok()) {
            status = directory->Fsync(IOOptions(), nullptr);
          }
          if (!status.ok()) {
            return status;
          }
        }
      }
    } catch (const std::bad_alloc&) {
      return Status::MemoryLimit();
    }
#ifndef NDEBUG
    for (auto& backup : repair_backups_) {
      TEST_SYNC_POINT_CALLBACK("Repairer::BackupReady", &backup);
    }
#endif
    return Status::OK();
  }

  void CleanupRepairBackups() {
    for (const auto& backup : repair_backups_) {
      const Status status = env_->DeleteFile(backup.second);
      if (!status.ok() && !IsMissingRepairMetadata(status)) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Cannot remove repair backup %s: %s",
                       backup.second.c_str(), status.ToString().c_str());
      }
    }
    for (const auto& [parent, directory] : backup_directories_) {
      if (directory.created) {
        const Status status = env_->DeleteDir(directory.path);
        if (!status.ok() && !IsMissingRepairMetadata(status)) {
          ROCKS_LOG_WARN(db_options_.info_log,
                         "Cannot remove repair backup directory %s: %s",
                         directory.path.c_str(), status.ToString().c_str());
        }
      }
    }
  }

  Status PublishManifest() {
    const auto& fs = env_->GetFileSystem();
    std::unique_ptr<FSDirectory> staging_directory;
    Status status = fs->NewDirectory(staging_dir_, IOOptions(),
                                     &staging_directory, nullptr);
    uint64_t descriptor_number = 0;
    if (status.ok()) {
      InstrumentedMutexLock lock(&mutex_);
      vset_->MarkFileNumberUsed(next_file_number_ - 1);
      descriptor_number = vset_->NewFileNumber();
      uint64_t log_number_floor = 1;
      for (const auto& [log, path] : logs_) {
        log_number_floor = std::max(log_number_floor, log + 1);
      }
      for (auto* cfd : *vset_->GetColumnFamilySet()) {
        VersionEdit edit;
        edit.SetLogNumber(log_number_floor);
        status = vset_->LogAndApply(cfd, ReadOptions(), WriteOptions(), &edit,
                                    &mutex_, staging_directory.get());
        if (!status.ok()) {
          return status;
        }
      }
      if (status.ok()) {
        status = vset_->Close(staging_directory.get(), &mutex_);
      }
    }
    if (!status.ok()) {
      return status;
    }
    for (const std::string& path : generated_directories_) {
      std::unique_ptr<FSDirectory> directory;
      status = fs->NewDirectory(path, IOOptions(), &directory, nullptr);
      if (status.ok()) {
        status = directory->Fsync(IOOptions(), nullptr);
      }
      if (!status.ok()) {
        return status;
      }
    }
    status = PrepareRepairBackups();
    if (!status.ok()) {
      return status;
    }
    destination_manifest_ = DescriptorFileName(dbname_, descriptor_number);
    status = CopyFile(
        fs, DescriptorFileName(staging_dir_, vset_->manifest_file_number()),
        db_options_.metadata_write_temperature, destination_manifest_,
        db_options_.metadata_write_temperature,
        /*size=*/0, /*use_fsync=*/true, /*io_tracer=*/nullptr);
    if (status.ok()) {
      status = ValidateManifest(destination_manifest_);
    }
    if (!status.ok()) {
      return status;
    }
    std::unique_ptr<FSDirectory> directory;
    status = fs->NewDirectory(dbname_, IOOptions(), &directory, nullptr);
    if (status.ok()) {
      status = directory->Fsync(IOOptions(), nullptr);
    }
    if (!status.ok()) {
      return status;
    }
    TEST_SYNC_POINT("Repairer::BeforePublishManifest");
    // SetCurrentFile can fail after its rename. Preserve the complete repair
    // and all its files once publication might have occurred.
    status =
        SetCurrentFile(WriteOptions(), fs.get(), dbname_, descriptor_number,
                       db_options_.metadata_write_temperature, directory.get(),
                       &publication_attempted_);
    if (!status.ok()) {
      if (publication_attempted_) {
        DiscardUnpublishedManifest(directory.get(), descriptor_number);
      }
      return status;
    }
    for (const auto& [source, backup] : repair_backups_) {
      const Status removed = env_->DeleteFile(source);
      ROCKS_LOG_INFO(db_options_.info_log, "Archived %s as %s: %s",
                     source.c_str(), backup.c_str(),
                     removed.ToString().c_str());
    }
    return Status::OK();
  }

  void CleanupStagingDirectory() {
    if (!staging_created_) {
      return;
    }
    std::vector<std::string> children;
    Status status = env_->GetChildren(staging_dir_, &children);
    if (status.ok()) {
      for (const std::string& child : children) {
        if (child == "." || child == "..") {
          continue;
        }
        status = env_->DeleteFile(staging_dir_ + "/" + child);
        if (!status.ok() && !status.IsNotFound()) {
          ROCKS_LOG_WARN(db_options_.info_log,
                         "Cannot clean repair staging file %s: %s",
                         child.c_str(), status.ToString().c_str());
        }
      }
      status = env_->DeleteDir(staging_dir_);
    }
    if (!status.ok() && !status.IsNotFound()) {
      ROCKS_LOG_WARN(db_options_.info_log,
                     "Cannot clean repair staging directory %s: %s",
                     staging_dir_.c_str(), status.ToString().c_str());
    }
  }
};

Status GetDefaultCFOptions(
    const std::vector<ColumnFamilyDescriptor>& column_families,
    ColumnFamilyOptions* res) {
  assert(res != nullptr);
  auto iter = std::find_if(column_families.begin(), column_families.end(),
                           [](const ColumnFamilyDescriptor& cfd) {
                             return cfd.name == kDefaultColumnFamilyName;
                           });
  if (iter == column_families.end()) {
    return Status::InvalidArgument(
        "column_families", "Must contain entry for default column family");
  }
  *res = iter->options;
  return Status::OK();
}
}  // anonymous namespace

Status RepairDB(const std::string& dbname, const DBOptions& db_options,
                const std::vector<ColumnFamilyDescriptor>& column_families) {
  ColumnFamilyOptions default_cf_opts;
  Status status = GetDefaultCFOptions(column_families, &default_cf_opts);
  if (!status.ok()) {
    return status;
  }

  Repairer repairer(dbname, db_options, column_families, default_cf_opts,
                    ColumnFamilyOptions() /* unknown_cf_opts */,
                    false /* create_unknown_cfs */);
  status = repairer.Run();
  if (status.ok()) {
    status = repairer.Close();
  }
  return status;
}

Status RepairDB(const std::string& dbname, const DBOptions& db_options,
                const std::vector<ColumnFamilyDescriptor>& column_families,
                const ColumnFamilyOptions& unknown_cf_opts) {
  ColumnFamilyOptions default_cf_opts;
  Status status = GetDefaultCFOptions(column_families, &default_cf_opts);
  if (!status.ok()) {
    return status;
  }

  Repairer repairer(dbname, db_options, column_families, default_cf_opts,
                    unknown_cf_opts, true /* create_unknown_cfs */);
  status = repairer.Run();
  if (status.ok()) {
    status = repairer.Close();
  }
  return status;
}

Status RepairDB(const std::string& dbname, const Options& options) {
  DBOptions db_options(options);
  ColumnFamilyOptions cf_options(options);

  Repairer repairer(dbname, db_options, {}, cf_options /* default_cf_opts */,
                    cf_options /* unknown_cf_opts */,
                    true /* create_unknown_cfs */);
  Status status = repairer.Run();
  if (status.ok()) {
    status = repairer.Close();
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
