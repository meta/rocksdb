//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_edit_handler.h"

#include <cinttypes>
#include <sstream>

#include "db/blob/blob_file_reader.h"
#include "db/blob/blob_source.h"
#include "db/version_edit.h"
#include "logging/logging.h"
#include "monitoring/persistent_stats_history.h"
#include "test_util/sync_point.h"
#include "util/udt_util.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Whether any edit of a MANIFEST unit carries a fence token.
bool UnitHasFenceToken(const std::vector<VersionEdit>& unit) {
  for (const VersionEdit& e : unit) {
    if (e.HasFenceToken()) {
      return true;
    }
  }
  return false;
}
}  // namespace

void VersionEditHandlerBase::Iterate(log::Reader& reader,
                                     Status* log_read_status) {
  Slice record;
  std::string scratch;
  assert(log_read_status);
  assert(log_read_status->ok());

  size_t recovered_edits = 0;
  Status s = Initialize();
  // Units that a gate held in an earlier Iterate() come first, in order.
  bool held = false;
  if (s.ok()) {
    s = DrainHeldUnits(&held, &recovered_edits);
  }
  while (reader.LastRecordEnd() < max_manifest_read_size_ && s.ok() &&
         reader.ReadRecord(&record, &scratch) && log_read_status->ok()) {
    VersionEdit edit;
    s = edit.DecodeFrom(record);
    if (s.ok()) {
      s = read_buffer_.AddEdit(&edit);
    }
    if (s.ok()) {
      const bool full_state = collecting_full_state_ && unit_gate_ != nullptr;
      if (edit.IsInAtomicGroup()) {
        if (read_buffer_.IsFull()) {
          last_valid_record_end_ = reader.LastRecordEnd();
          std::vector<VersionEdit> unit =
              std::move(read_buffer_.replay_buffer());
          read_buffer_.Clear();
          if (full_state) {
            for (VersionEdit& e : unit) {
              full_state_unit_.push_back(std::move(e));
            }
            unit = std::move(full_state_unit_);
            full_state_unit_.clear();
            collecting_full_state_ = false;
          }
          s = ProcessUnit(std::move(unit), full_state, &held, &recovered_edits);
        }
      } else if (full_state) {
        last_valid_record_end_ = reader.LastRecordEnd();
        full_state_unit_.push_back(std::move(edit));
      } else {
        last_valid_record_end_ = reader.LastRecordEnd();
        if (unit_gate_ == nullptr) {
          // A reader without a gate (recovery, secondary, follower) applies
          // the edit in place, so that it builds no unit per record.
          ColumnFamilyData* cfd = nullptr;
          s = ApplyVersionEdit(edit, &cfd);
          if (s.ok()) {
            ++recovered_edits;
          }
        } else {
          std::vector<VersionEdit> unit;
          unit.push_back(std::move(edit));
          s = ProcessUnit(std::move(unit), /*is_full_state=*/false, &held,
                          &recovered_edits);
        }
      }
    }
  }
  if (s.ok() && !log_read_status->ok()) {
    s = *log_read_status;
  }

  CheckIterationResult(reader, &s);

  if (!s.ok()) {
    if (s.IsCorruption()) {
      // when we find a Corruption error, something is
      // wrong with the underlying file. in this case we
      // want to report the filename, so in here we append
      // the filename to the Corruption message
      assert(reader.file());

      // build a new error message
      std::stringstream message;
      // append previous dynamic state message
      const char* state = s.getState();
      if (state != nullptr) {
        message << state;
        message << ' ';
      }
      // append the filename to the corruption message
      message << " The file " << reader.file()->file_name()
              << " may be corrupted.";
      // overwrite the status with the extended status
      s = Status(s.code(), s.subcode(), s.severity(), message.str());
    }
    status_ = s;
  }
  TEST_SYNC_POINT_CALLBACK("VersionEditHandlerBase::Iterate:Finish",
                           &recovered_edits);
}

Status VersionEditHandlerBase::ApplyUnit(std::vector<VersionEdit>& unit,
                                         size_t* recovered_edits) {
  assert(!unit.empty());
  ColumnFamilyData* cfd = nullptr;
  Status s;
  bool in_group = false;
  for (size_t i = 0; s.ok() && i < unit.size(); i++) {
    // Only a full-state unit has records before its atomic group.
    if (unit[i].IsInAtomicGroup() && !in_group) {
      in_group = true;
      s = OnAtomicGroupReplayBegin();
      if (!s.ok()) {
        break;
      }
    }
    s = ApplyVersionEdit(unit[i], &cfd);
    if (s.ok()) {
      ++*recovered_edits;
    }
  }
  if (s.ok() && in_group) {
    s = OnAtomicGroupReplayEnd();
  }
  return s;
}

Status VersionEditHandlerBase::ProcessUnit(std::vector<VersionEdit>&& unit,
                                           bool is_full_state, bool* held,
                                           size_t* recovered_edits) {
  if (unit_gate_ != nullptr) {
    unit_gate_->OnUnitRead(unit);
    if (!*held) {
      const Status gate_status =
          unit_gate_->CheckUnit(unit, is_full_state, /*in_run=*/false);
      if (!gate_status.ok()) {
        *held = true;
      }
    }
    if (*held) {
      const bool has_token = UnitHasFenceToken(unit);
      OnUnitHeld(unit);
      held_units_.push_back(HeldUnit{std::move(unit), is_full_state});
      // A tokened unit can end the run that the held units wait for, so that
      // the run applies in this Iterate().
      // Cost: each drain checks a waiting full state again. So while the
      // reader is behind, the first pass after a switch checks the full state
      // once for each tokened unit that it reads, under the DB mutex.
      return has_token ? DrainHeldUnits(held, recovered_edits) : Status::OK();
    }
  }
  return ApplyUnit(unit, recovered_edits);
}

bool VersionEditHandlerBase::HasHeldTokenedUnit() const {
  for (const HeldUnit& unit : held_units_) {
    if (unit.is_full_state) {
      continue;
    }
    for (const VersionEdit& e : unit.edits) {
      if (e.HasFenceToken()) {
        return true;
      }
    }
  }
  return false;
}

Status VersionEditHandlerBase::DrainHeldUnits(bool* held,
                                              size_t* recovered_edits) {
  // Only a pass with a gate holds units, and the gate stays for the life of
  // the tailer.
  assert(held_units_.empty() || unit_gate_ != nullptr);
  *held = false;
  Status s;
  while (s.ok() && unit_gate_ != nullptr && !held_units_.empty()) {
    HeldUnit& front = held_units_.front();
    Status gate_status = unit_gate_->CheckUnit(front.edits, front.is_full_state,
                                               /*in_run=*/false);
    if (gate_status.ok()) {
      s = ApplyUnit(front.edits, recovered_edits);
      held_units_.pop_front();
      continue;
    }
    if (!unit_gate_->HoldWaitsForToken()) {
      *held = true;
      break;
    }
    // Run release. The front unit is held because it waits for a token. The
    // run ends at the first later held unit with a token (the front unit can
    // carry a token itself: the full state of a new MANIFEST). Then check the
    // units before it again, with `in_run` = true, check the tokened unit, and
    // apply them all only if every check passes. The front unit is checked
    // twice: once above, and once here as part of the run.
    size_t end = 1;
    while (end < held_units_.size() &&
           !UnitHasFenceToken(held_units_[end].edits)) {
      ++end;
    }
    if (end == held_units_.size()) {
      *held = true;
      break;
    }
    // Check every unit of the run before any of them applies: the check of
    // the tokened unit changes the gate's state, and a failure in the middle
    // must leave nothing applied.
    gate_status = Status::OK();
    for (size_t i = 0; gate_status.ok() && i < end; ++i) {
      gate_status = unit_gate_->CheckUnit(
          held_units_[i].edits, held_units_[i].is_full_state, /*in_run=*/true);
    }
    if (gate_status.ok()) {
      gate_status = unit_gate_->CheckUnit(held_units_[end].edits,
                                          held_units_[end].is_full_state,
                                          /*in_run=*/false);
    }
    if (!gate_status.ok()) {
      *held = true;
      break;
    }
    for (size_t i = 0; s.ok() && i <= end; ++i) {
      s = ApplyUnit(held_units_.front().edits, recovered_edits);
      held_units_.pop_front();
    }
  }
  return s;
}

Status ListColumnFamiliesHandler::ApplyVersionEdit(
    VersionEdit& edit, ColumnFamilyData** /*unused*/) {
  Status s;
  uint32_t cf_id = edit.GetColumnFamily();
  if (edit.IsColumnFamilyAdd()) {
    if (column_family_names_.find(cf_id) != column_family_names_.end()) {
      s = Status::Corruption("Manifest adding the same column family twice");
    } else {
      column_family_names_.insert({cf_id, edit.GetColumnFamilyName()});
    }
  } else if (edit.IsColumnFamilyDrop()) {
    if (column_family_names_.find(cf_id) == column_family_names_.end()) {
      s = Status::Corruption("Manifest - dropping non-existing column family");
    } else {
      column_family_names_.erase(cf_id);
    }
  }
  return s;
}

Status FileChecksumRetriever::FetchFileChecksumList(
    FileChecksumList& file_checksum_list) {
  Status s = Status::OK();
  for (const auto& [cf, file_checksums] : cf_file_checksums_) {
    [[maybe_unused]] const auto& _ = cf;
    for (const auto& [file_number, info] : file_checksums) {
      if (!(s = file_checksum_list.InsertOneFileChecksum(
                file_number, info.first, info.second))
               .ok()) {
        break;
      }
    }
  }
  return s;
}

Status FileChecksumRetriever::ApplyVersionEdit(VersionEdit& edit,
                                               ColumnFamilyData** /*unused*/) {
  uint32_t column_family_id = edit.GetColumnFamily();
  if (edit.IsColumnFamilyDrop()) {
    cf_file_checksums_.erase(column_family_id);
  }
  for (const auto& deleted_file : edit.GetDeletedFiles()) {
    if (cf_file_checksums_.find(column_family_id) == cf_file_checksums_.end()) {
      return Status::NotFound();
    }
    if (cf_file_checksums_[column_family_id].find(deleted_file.second) ==
        cf_file_checksums_[column_family_id].end()) {
      return Status::NotFound();
    }
    cf_file_checksums_[column_family_id].erase(deleted_file.second);
  }
  for (const auto& new_file : edit.GetNewFiles()) {
    cf_file_checksums_[column_family_id].emplace(
        new_file.second.fd.GetNumber(),
        std::make_pair(new_file.second.file_checksum,
                       new_file.second.file_checksum_func_name));
  }
  for (const auto& new_blob_file : edit.GetBlobFileAdditions()) {
    std::string checksum_value = new_blob_file.GetChecksumValue();
    std::string checksum_method = new_blob_file.GetChecksumMethod();
    assert(checksum_value.empty() == checksum_method.empty());
    if (checksum_method.empty()) {
      checksum_value = kUnknownFileChecksum;
      checksum_method = kUnknownFileChecksumFuncName;
    }
    cf_file_checksums_[column_family_id].emplace(
        new_blob_file.GetBlobFileNumber(),
        std::make_pair(checksum_value, checksum_method));
  }
  return Status::OK();
}

VersionEditHandler::VersionEditHandler(
    bool read_only, std::vector<ColumnFamilyDescriptor> column_families,
    VersionSet* version_set, bool track_found_and_missing_files,
    bool no_error_if_files_missing, const std::shared_ptr<IOTracer>& io_tracer,
    const ReadOptions& read_options, bool skip_load_table_files,
    bool allow_incomplete_valid_version,
    EpochNumberRequirement epoch_number_requirement)
    : VersionEditHandlerBase(read_options),
      read_only_(read_only),
      column_families_(std::move(column_families)),
      version_set_(version_set),
      track_found_and_missing_files_(track_found_and_missing_files),
      no_error_if_files_missing_(no_error_if_files_missing),
      io_tracer_(io_tracer),
      skip_load_table_files_(skip_load_table_files),
      initialized_(false),
      allow_incomplete_valid_version_(allow_incomplete_valid_version),
      epoch_number_requirement_(epoch_number_requirement) {
  assert(version_set_ != nullptr);
}

Status VersionEditHandler::Initialize() {
  Status s;
  if (!initialized_) {
    for (const auto& cf_desc : column_families_) {
      name_to_options_.emplace(cf_desc.name, cf_desc.options);
    }
    auto default_cf_iter = name_to_options_.find(kDefaultColumnFamilyName);
    if (default_cf_iter == name_to_options_.end()) {
      s = Status::InvalidArgument("Default column family not specified");
    }
    if (s.ok()) {
      VersionEdit default_cf_edit;
      default_cf_edit.AddColumnFamily(kDefaultColumnFamilyName);
      default_cf_edit.SetColumnFamily(0);
      ColumnFamilyData* cfd =
          CreateCfAndInit(default_cf_iter->second, default_cf_edit);
      assert(cfd != nullptr);
#ifdef NDEBUG
      (void)cfd;
#endif
      initialized_ = true;
    }
  }
  return s;
}

Status VersionEditHandler::ApplyVersionEdit(VersionEdit& edit,
                                            ColumnFamilyData** cfd) {
  Status s;
  if (edit.IsColumnFamilyAdd()) {
    s = OnColumnFamilyAdd(edit, cfd);
  } else if (edit.IsColumnFamilyDrop()) {
    s = OnColumnFamilyDrop(edit, cfd);
  } else if (edit.IsWalAddition()) {
    s = OnWalAddition(edit);
  } else if (edit.IsWalDeletion()) {
    s = OnWalDeletion(edit);
  } else {
    s = OnNonCfOperation(edit, cfd);
  }
  if (s.ok()) {
    assert(cfd != nullptr);
    s = ExtractInfoFromVersionEdit(*cfd, edit);
  }
  return s;
}

Status VersionEditHandler::OnColumnFamilyAdd(VersionEdit& edit,
                                             ColumnFamilyData** cfd) {
  bool do_not_open_cf = false;
  bool cf_in_builders = false;
  CheckColumnFamilyId(edit, &do_not_open_cf, &cf_in_builders);

  assert(cfd != nullptr);
  *cfd = nullptr;
  const std::string& cf_name = edit.GetColumnFamilyName();
  Status s;
  if (cf_in_builders || do_not_open_cf) {
    s = Status::Corruption("MANIFEST adding the same column family twice: " +
                           cf_name);
  }
  if (s.ok()) {
    auto cf_options = name_to_options_.find(cf_name);
    // implicitly add persistent_stats column family without requiring user
    // to specify
    ColumnFamilyData* tmp_cfd = nullptr;
    bool is_persistent_stats_column_family =
        cf_name.compare(kPersistentStatsColumnFamilyName) == 0;
    if (cf_options == name_to_options_.end() &&
        !is_persistent_stats_column_family) {
      do_not_open_column_families_.emplace(edit.GetColumnFamily(), cf_name);
    } else {
      if (is_persistent_stats_column_family) {
        ColumnFamilyOptions cfo;
        OptimizeForPersistentStats(&cfo);
        tmp_cfd = CreateCfAndInit(cfo, edit);
      } else {
        tmp_cfd = CreateCfAndInit(cf_options->second, edit);
      }
      *cfd = tmp_cfd;
    }
  }
  return s;
}

Status VersionEditHandler::OnColumnFamilyDrop(VersionEdit& edit,
                                              ColumnFamilyData** cfd) {
  bool do_not_open_cf = false;
  bool cf_in_builders = false;
  CheckColumnFamilyId(edit, &do_not_open_cf, &cf_in_builders);

  assert(cfd != nullptr);
  *cfd = nullptr;
  ColumnFamilyData* tmp_cfd = nullptr;
  Status s;
  if (cf_in_builders) {
    tmp_cfd = DestroyCfAndCleanup(edit);
  } else if (do_not_open_cf) {
    do_not_open_column_families_.erase(edit.GetColumnFamily());
  } else {
    s = Status::Corruption("MANIFEST - dropping non-existing column family");
  }
  *cfd = tmp_cfd;
  return s;
}

Status VersionEditHandler::OnWalAddition(VersionEdit& edit) {
  assert(edit.IsWalAddition());
  return version_set_->wals_.AddWals(edit.GetWalAdditions());
}

Status VersionEditHandler::OnWalDeletion(VersionEdit& edit) {
  assert(edit.IsWalDeletion());
  return version_set_->wals_.DeleteWalsBefore(
      edit.GetWalDeletion().GetLogNumber());
}

Status VersionEditHandler::OnNonCfOperation(VersionEdit& edit,
                                            ColumnFamilyData** cfd) {
  bool do_not_open_cf = false;
  bool cf_in_builders = false;
  CheckColumnFamilyId(edit, &do_not_open_cf, &cf_in_builders);

  assert(cfd != nullptr);
  *cfd = nullptr;
  Status s;
  if (!do_not_open_cf) {
    if (!cf_in_builders) {
      s = Status::Corruption(
          "MANIFEST record referencing unknown column family");
    }
    ColumnFamilyData* tmp_cfd = nullptr;
    if (s.ok()) {
      tmp_cfd = version_set_->GetColumnFamilySet()->GetColumnFamily(
          edit.GetColumnFamily());
      assert(tmp_cfd != nullptr);
      // It's important to handle file boundaries before `MaybeCreateVersion`
      // because `VersionEditHandlerPointInTime::MaybeCreateVersion` does
      // `FileMetaData` verification that involves the file boundaries.
      // All `VersionEditHandlerBase` subclasses that need to deal with
      // `FileMetaData` for new files are also subclasses of
      // `VersionEditHandler`, so it's sufficient to do the file boundaries
      // handling in this method.
      s = MaybeHandleFileBoundariesForNewFiles(edit, tmp_cfd);
      if (!s.ok()) {
        return s;
      }
      s = MaybeCreateVersionBeforeApplyEdit(edit, tmp_cfd,
                                            /*force_create_version=*/false);
    }
    *cfd = tmp_cfd;
  }
  return s;
}

void VersionEditHandler::CheckColumnFamilyId(const VersionEdit& edit,
                                             bool* do_not_open_cf,
                                             bool* cf_in_builders) const {
  assert(do_not_open_cf != nullptr);
  assert(cf_in_builders != nullptr);
  // Not found means that user didn't supply that column
  // family option AND we encountered column family add
  // record. Once we encounter column family drop record,
  // we will delete the column family from
  // do_not_open_column_families_.
  uint32_t cf_id = edit.GetColumnFamily();
  bool in_do_not_open = do_not_open_column_families_.find(cf_id) !=
                        do_not_open_column_families_.end();
  // in builders means that user supplied that column family
  // option AND that we encountered column family add record
  bool in_builders = builders_.find(cf_id) != builders_.end();
  // They cannot both be true
  assert(!(in_do_not_open && in_builders));
  *do_not_open_cf = in_do_not_open;
  *cf_in_builders = in_builders;
}

void VersionEditHandler::OnUnitHeld(const std::vector<VersionEdit>& unit) {
  // A held unit is not applied, but its next file number is DB-wide and
  // changes no Version and no read. Keep the largest one, so that a MANIFEST
  // whose only regular edit is held still gives a next file number: for
  // example, a full state (which carries none) followed by a held writer
  // flush.
  for (const VersionEdit& e : unit) {
    if (e.HasNextFile() &&
        (!version_edit_params_.HasNextFile() ||
         e.GetNextFile() > version_edit_params_.GetNextFile())) {
      version_edit_params_.SetNextFile(e.GetNextFile());
    }
  }
}

void VersionEditHandler::CheckIterationResult(const log::Reader& reader,
                                              Status* s) {
  assert(s != nullptr);
  assert(version_set_ != nullptr);
  if (!s->ok()) {
    // Do nothing here.
  } else if (!version_edit_params_.HasLogNumber() ||
             !version_edit_params_.HasNextFile() ||
             !version_edit_params_.HasLastSequence()) {
    std::string msg("no ");
    if (!version_edit_params_.HasLogNumber()) {
      msg.append("log_file_number, ");
    }
    if (!version_edit_params_.HasNextFile()) {
      msg.append("next_file_number, ");
    }
    if (!version_edit_params_.HasLastSequence()) {
      msg.append("last_sequence, ");
    }
    msg = msg.substr(0, msg.size() - 2);
    msg.append(" entry in MANIFEST");
    *s = Status::Corruption(msg);
  }
  // There were some column families in the MANIFEST that weren't specified
  // in the argument. This is OK in read_only mode
  if (s->ok() && MustOpenAllColumnFamilies() &&
      !do_not_open_column_families_.empty()) {
    std::string msg;
    for (const auto& cf : do_not_open_column_families_) {
      msg.append(", ");
      msg.append(cf.second);
    }
    msg = msg.substr(2);
    *s = Status::InvalidArgument("Column families not opened: " + msg);
  }
  if (s->ok()) {
    version_set_->GetColumnFamilySet()->UpdateMaxColumnFamily(
        version_edit_params_.GetMaxColumnFamily());
    version_set_->MarkMinLogNumberToKeep(
        version_edit_params_.GetMinLogNumberToKeep());
    version_set_->MarkFileNumberUsed(version_edit_params_.GetPrevLogNumber());
    version_set_->MarkFileNumberUsed(version_edit_params_.GetLogNumber());
    for (auto* cfd : *(version_set_->GetColumnFamilySet())) {
      if (cfd->IsDropped()) {
        continue;
      }
      auto builder_iter = builders_.find(cfd->GetID());
      assert(builder_iter != builders_.end());
      auto* builder = builder_iter->second->version_builder();
      if (!builder->CheckConsistencyForNumLevels()) {
        *s = Status::InvalidArgument(
            "db has more levels than options.num_levels");
        break;
      }
    }
  }
  if (s->ok()) {
    for (auto* cfd : *(version_set_->GetColumnFamilySet())) {
      if (cfd->IsDropped()) {
        continue;
      }
      if (version_set_->unchanging()) {
        cfd->table_cache()->SetTablesAreImmortal();
      }
      *s = LoadTables(cfd, /*prefetch_index_and_filter_in_cache=*/false,
                      /*is_initial_load=*/true);
      if (!s->ok()) {
        // If s is IOError::PathNotFound, then we mark the db as corrupted.
        if (s->IsPathNotFound()) {
          *s = Status::Corruption("Corruption: " + s->ToString());
        }
        break;
      }
    }
  }

  if (s->ok()) {
    for (auto* cfd : *(version_set_->column_family_set_)) {
      if (cfd->IsDropped()) {
        continue;
      }
      assert(cfd->initialized());
      VersionEdit edit;
      *s = MaybeCreateVersionBeforeApplyEdit(edit, cfd,
                                             /*force_create_version=*/true);
      if (!s->ok()) {
        break;
      }
    }
  }
  if (s->ok()) {
    version_set_->manifest_file_size_ = reader.GetReadOffset();
    assert(version_set_->manifest_file_size_ > 0);
    version_set_->manifest_recovery_last_valid_record_end_ =
        last_valid_record_end_;
    version_set_->manifest_last_valid_record_end_ = last_valid_record_end_;
    version_set_->manifest_last_valid_record_end_file_number_ =
        version_set_->manifest_file_number_;
    version_set_->next_file_number_.store(version_edit_params_.GetNextFile() +
                                          1);
    version_set_->committed_next_file_number_ =
        version_edit_params_.GetNextFile();
    SequenceNumber last_seq = version_edit_params_.GetLastSequence();
    assert(last_seq != kMaxSequenceNumber);
    if (last_seq != kMaxSequenceNumber &&
        last_seq > version_set_->last_allocated_sequence_.load()) {
      version_set_->last_allocated_sequence_.store(last_seq);
    }
    if (last_seq != kMaxSequenceNumber &&
        last_seq > version_set_->last_published_sequence_.load()) {
      version_set_->last_published_sequence_.store(last_seq);
    }
    if (last_seq != kMaxSequenceNumber &&
        last_seq > version_set_->last_sequence_.load()) {
      version_set_->last_sequence_.store(last_seq);
    }
    if (last_seq != kMaxSequenceNumber &&
        last_seq > version_set_->descriptor_last_sequence_) {
      // This is the maximum last sequence of all `VersionEdit`s iterated. It
      // may be greater than the maximum `largest_seqno` of all files in case
      // the newest data referred to by the MANIFEST has been dropped or had its
      // sequence number zeroed through compaction.
      version_set_->descriptor_last_sequence_ = last_seq;
    }
    version_set_->prev_log_number_ = version_edit_params_.GetPrevLogNumber();
  }
}

ColumnFamilyData* VersionEditHandler::CreateCfAndInit(
    const ColumnFamilyOptions& cf_options, const VersionEdit& edit) {
  uint32_t cf_id = edit.GetColumnFamily();
  ColumnFamilyData* cfd = version_set_->CreateColumnFamily(
      cf_options, read_options_, &edit, read_only_,
      /*options_are_sanitized=*/false);
  assert(cfd != nullptr);
  cfd->set_initialized();
  assert(builders_.find(cf_id) == builders_.end());
  VersionBuilderUPtr builder(new BaseReferencedVersionBuilder(
      cfd, cfd->current(), this, track_found_and_missing_files_,
      allow_incomplete_valid_version_));
  if (record_missing_blob_files_as_dropped_) {
    builder->version_builder()->RecordMissingBlobFilesAsDropped();
  }
  builders_.emplace(cf_id, std::move(builder));
  return cfd;
}

ColumnFamilyData* VersionEditHandler::DestroyCfAndCleanup(
    const VersionEdit& edit) {
  uint32_t cf_id = edit.GetColumnFamily();
  auto builder_iter = builders_.find(cf_id);
  assert(builder_iter != builders_.end());
  builders_.erase(builder_iter);
  ColumnFamilyData* ret =
      version_set_->GetColumnFamilySet()->GetColumnFamily(cf_id);
  assert(ret != nullptr);
  ret->SetDropped();
  ret->UnrefAndTryDelete();
  ret = nullptr;
  return ret;
}

Status VersionEditHandler::MaybeCreateVersionBeforeApplyEdit(
    const VersionEdit& edit, ColumnFamilyData* cfd, bool force_create_version) {
  assert(cfd->initialized());
  auto builder_iter = builders_.find(cfd->GetID());
  assert(builder_iter != builders_.end());
  auto* builder = builder_iter->second->version_builder();
  if (force_create_version) {
    auto* v = new Version(cfd, version_set_, version_set_->file_options_,
                          cfd->GetLatestMutableCFOptions(), io_tracer_,
                          version_set_->current_version_number_++,
                          epoch_number_requirement_);
    Status s = builder->SaveTo(v->storage_info());
    if (!s.ok()) {
      // The recovered Version was not installed, so the column family's
      // current Version is still empty. Applying `edit` would succeed against
      // that empty base and mask this failure.
      delete v;
      return s;
    }
    // Install new version
    v->PrepareAppend(
        read_options_,
        !(version_set_->db_options_->skip_stats_update_on_db_open));
    version_set_->AppendVersion(cfd, v);
  }
  return builder->Apply(&edit);
}

Status VersionEditHandler::LoadTables(ColumnFamilyData* cfd,
                                      bool prefetch_index_and_filter_in_cache,
                                      bool is_initial_load) {
  bool skip_load_table_files = skip_load_table_files_;
  TEST_SYNC_POINT_CALLBACK(
      "VersionEditHandler::LoadTables:skip_load_table_files",
      &skip_load_table_files);
  if (skip_load_table_files) {
    return Status::OK();
  }
  assert(cfd != nullptr);
  assert(!cfd->IsDropped());
  auto builder_iter = builders_.find(cfd->GetID());
  assert(builder_iter != builders_.end());
  assert(builder_iter->second != nullptr);
  VersionBuilder* builder = builder_iter->second->version_builder();
  assert(builder);
  const auto& moptions = cfd->GetLatestMutableCFOptions();
  Status s = builder->LoadTableHandlers(
      cfd->internal_stats(), FileOpeningThreads(),
      prefetch_index_and_filter_in_cache, is_initial_load, moptions,
      MaxFileSizeForL0MetaPin(moptions), read_options_);
  if ((s.IsPathNotFound() || s.IsCorruption()) && no_error_if_files_missing_) {
    s = Status::OK();
  }
  if (!s.ok() && !version_set_->db_options_->paranoid_checks) {
    s = Status::OK();
  }
  return s;
}

Status VersionEditHandler::ExtractInfoFromVersionEdit(ColumnFamilyData* cfd,
                                                      const VersionEdit& edit) {
  Status s;
  if (edit.HasDbId()) {
    version_set_->db_id_ = edit.GetDbId();
    version_edit_params_.SetDBId(edit.GetDbId());
  }
  if (cfd != nullptr) {
    if (edit.HasLogNumber()) {
      if (cfd->GetLogNumber() > edit.GetLogNumber()) {
        ROCKS_LOG_WARN(
            version_set_->db_options()->info_log,
            "MANIFEST corruption detected, but ignored - Log numbers in "
            "records NOT monotonically increasing");
      } else {
        cfd->SetLogNumber(edit.GetLogNumber());
        version_edit_params_.SetLogNumber(edit.GetLogNumber());
      }
    }
    if (edit.HasComparatorName()) {
      bool mark_sst_files_has_no_udt = false;
      // If `persist_user_defined_timestamps` flag is recorded in manifest, it
      // is guaranteed to be in the same VersionEdit as comparator. Otherwise,
      // it's not recorded and it should have default value true.
      s = ValidateUserDefinedTimestampsOptions(
          cfd->user_comparator(), edit.GetComparatorName(),
          cfd->ioptions().persist_user_defined_timestamps,
          edit.GetPersistUserDefinedTimestamps(), &mark_sst_files_has_no_udt);
      if (!s.ok() && cf_to_cmp_names_) {
        cf_to_cmp_names_->emplace(cfd->GetID(), edit.GetComparatorName());
      }
      if (mark_sst_files_has_no_udt) {
        cfds_to_mark_no_udt_.insert(cfd->GetID());
      }
    }
    if (edit.HasFullHistoryTsLow()) {
      const std::string& new_ts = edit.GetFullHistoryTsLow();
      cfd->SetFullHistoryTsLow(new_ts);
    }
  }

  if (s.ok()) {
    if (edit.HasPrevLogNumber()) {
      version_edit_params_.SetPrevLogNumber(edit.GetPrevLogNumber());
    }
    if (edit.HasNextFile()) {
      version_edit_params_.SetNextFile(edit.GetNextFile());
    }
    if (edit.HasMaxColumnFamily()) {
      version_edit_params_.SetMaxColumnFamily(edit.GetMaxColumnFamily());
    }
    if (edit.HasMinLogNumberToKeep()) {
      version_edit_params_.SetMinLogNumberToKeep(
          std::max(version_edit_params_.GetMinLogNumberToKeep(),
                   edit.GetMinLogNumberToKeep()));
    }
    if (edit.HasLastSequence()) {
      // `VersionEdit::last_sequence_`s are assumed to be non-decreasing within
      // one MANIFEST file. This is legacy behavior that cannot change without
      // breaking downgrade compatibility.
      assert(!version_edit_params_.HasLastSequence() ||
             last_sequence_from_previous_manifest_ ||
             version_edit_params_.GetLastSequence() <= edit.GetLastSequence());
      version_edit_params_.SetLastSequence(edit.GetLastSequence());
      last_sequence_from_previous_manifest_ = false;
    }
    if (edit.HasLastCompactedManifestFileSize()) {
      version_set_->last_compacted_manifest_file_size_ =
          edit.GetLastCompactedManifestFileSize();
      version_set_->TuneMaxManifestFileSize();
    }
    if (edit.HasCommittedOptionsFileNumber()) {
      assert(version_set_ != nullptr);
      version_set_->ApplyCommittedOptionsFileNumber(
          edit.GetCommittedOptionsFileNumber());
    }
    if (edit.HasFenceToken()) {
      const uint64_t ordinal = edit.GetFenceOrdinal();
      const bool may_repeat =
          fence_ordinal_may_repeat_ || !fence_token_seen_in_file_;
      if (fence_ordinal_.has_value() &&
          (ordinal < *fence_ordinal_ ||
           (ordinal == *fence_ordinal_ && !may_repeat))) {
        return Status::Corruption(
            "MANIFEST fence token ordinals are not strictly increasing");
      }
      fence_ordinal_ = ordinal;
      fence_token_seen_in_file_ = true;
      version_set_->ApplyFenceToken(
          edit, may_be_full_state_ && edit.IsInAtomicGroup());
    }
    // End the part of the file that can be the full state at the last record
    // of the first atomic group, or at the first edit outside a group that has
    // a last sequence number. The example at
    // VersionSet::latest_fence_token_last_sequence() shows the layout.
    if ((!edit.IsInAtomicGroup() && edit.HasLastSequence()) ||
        (edit.IsInAtomicGroup() && edit.GetRemainingEntries() == 0)) {
      may_be_full_state_ = false;
    }
    // Only the later edits of the same atomic group may repeat the ordinal.
    // An edit outside a group (for example the untokened WAL edit that follows
    // a flush group), or the last edit of a group, ends that.
    if (edit.HasFenceToken() && edit.IsInAtomicGroup() &&
        edit.GetRemainingEntries() > 0) {
      fence_ordinal_may_repeat_ = true;
    } else if (!edit.IsInAtomicGroup() || edit.GetRemainingEntries() == 0) {
      fence_ordinal_may_repeat_ = false;
    }
    if (!version_edit_params_.HasPrevLogNumber()) {
      version_edit_params_.SetPrevLogNumber(0);
    }
  }
  return s;
}

Status VersionEditHandler::MaybeHandleFileBoundariesForNewFiles(
    VersionEdit& edit, const ColumnFamilyData* cfd) {
  if (edit.GetNewFiles().empty()) {
    return Status::OK();
  }
  auto ucmp = cfd->user_comparator();
  assert(ucmp);
  size_t ts_sz = ucmp->timestamp_size();
  if (ts_sz == 0) {
    return Status::OK();
  }

  VersionEdit::NewFiles& new_files = edit.GetMutableNewFiles();
  assert(!new_files.empty());
  // If true, enabling user-defined timestamp is detected for this column
  // family. All its existing SST files need to have the file boundaries handled
  // and their `persist_user_defined_timestamps` flag set to false regardless of
  // its existing value.
  bool mark_existing_ssts_with_no_udt =
      cfds_to_mark_no_udt_.find(cfd->GetID()) != cfds_to_mark_no_udt_.end();
  bool file_boundaries_need_handling = false;
  for (auto& new_file : new_files) {
    FileMetaData& meta = new_file.second;
    if (meta.user_defined_timestamps_persisted &&
        !mark_existing_ssts_with_no_udt) {
      // `FileMetaData.user_defined_timestamps_persisted` field is the value of
      // the flag `AdvancedColumnFamilyOptions.persist_user_defined_timestamps`
      // at the time when the SST file was created. As a result, all added SST
      // files in one `VersionEdit` should have the same value for it.
      if (file_boundaries_need_handling) {
        return Status::Corruption(
            "New files in one VersionEdit has different "
            "user_defined_timestamps_persisted value.");
      }
      break;
    }
    file_boundaries_need_handling = true;
    assert(!meta.user_defined_timestamps_persisted ||
           mark_existing_ssts_with_no_udt);
    if (mark_existing_ssts_with_no_udt) {
      meta.user_defined_timestamps_persisted = false;
    }
    std::string smallest_buf;
    std::string largest_buf;
    Slice largest_slice = meta.largest.Encode();
    PadInternalKeyWithMinTimestamp(&smallest_buf, meta.smallest.Encode(),
                                   ts_sz);
    auto largest_footer = ExtractInternalKeyFooter(largest_slice);
    if (largest_footer == kRangeTombstoneSentinel) {
      PadInternalKeyWithMaxTimestamp(&largest_buf, largest_slice, ts_sz);
    } else {
      PadInternalKeyWithMinTimestamp(&largest_buf, largest_slice, ts_sz);
    }
    meta.smallest.DecodeFrom(smallest_buf);
    meta.largest.DecodeFrom(largest_buf);
  }
  return Status::OK();
}

VersionEditHandlerPointInTime::VersionEditHandlerPointInTime(
    bool read_only, std::vector<ColumnFamilyDescriptor> column_families,
    VersionSet* version_set, const std::shared_ptr<IOTracer>& io_tracer,
    const ReadOptions& read_options, bool allow_incomplete_valid_version,
    bool record_missing_blob_files_as_dropped, bool trust_manifest_recovery,
    bool defer_sst_file_opening,
    EpochNumberRequirement epoch_number_requirement)
    : VersionEditHandler(read_only, std::move(column_families), version_set,
                         /*track_found_and_missing_files=*/true,
                         /*no_error_if_files_missing=*/true, io_tracer,
                         read_options, /*skip_load_table_files=*/false,
                         allow_incomplete_valid_version,
                         epoch_number_requirement),
      atomic_update_versions_missing_(0),
      trust_manifest_recovery_(trust_manifest_recovery),
      defer_sst_file_opening_(defer_sst_file_opening) {
  assert(!record_missing_blob_files_as_dropped ||
         allow_incomplete_valid_version);
  record_missing_blob_files_as_dropped_ = record_missing_blob_files_as_dropped;
}

VersionEditHandlerPointInTime::~VersionEditHandlerPointInTime() {
  for (const auto& cfid_and_version : atomic_update_versions_) {
    delete cfid_and_version.second.version;
  }
  for (const auto& elem : versions_) {
    delete elem.second.version;
  }
  versions_.clear();
}

Status VersionEditHandlerPointInTime::OnAtomicGroupReplayBegin() {
  if (in_atomic_group_) {
    return Status::Corruption("unexpected AtomicGroup start");
  }

  // The AtomicGroup that is about to begin may block column families in a valid
  // state from saving any more updates. So we should save any valid states
  // before proceeding.
  for (const auto& cfid_and_builder : builders_) {
    ColumnFamilyData* cfd = version_set_->GetColumnFamilySet()->GetColumnFamily(
        cfid_and_builder.first);
    assert(!cfd->IsDropped());
    assert(cfd->initialized());
    VersionEdit edit;
    Status s = MaybeCreateVersionBeforeApplyEdit(
        edit, cfd, true /* force_create_version */);
    if (!s.ok()) {
      return s;
    }
  }

  // An old AtomicGroup is incomplete. Throw away the versions that failed to
  // complete it. They must not be used for completing the upcoming
  // AtomicGroup since they are too old.
  for (auto& cfid_and_version : atomic_update_versions_) {
    delete cfid_and_version.second.version;
  }

  in_atomic_group_ = true;
  // We lazily assume the column families that exist at this point are all
  // involved in the AtomicGroup. Overestimating the scope of the AtomicGroup
  // will sometimes cause less data to be recovered, which is fine for
  // best-effort recovery.
  atomic_update_versions_.clear();
  for (const auto& cfid_and_builder : builders_) {
    atomic_update_versions_[cfid_and_builder.first] = PointInTimeVersion();
  }
  atomic_update_versions_missing_ = atomic_update_versions_.size();
  return Status::OK();
}

Status VersionEditHandlerPointInTime::OnAtomicGroupReplayEnd() {
  if (!in_atomic_group_) {
    return Status::Corruption("unexpected AtomicGroup end");
  }
  in_atomic_group_ = false;

  // The AtomicGroup must not have changed the column families. We don't support
  // CF adds or drops in an AtomicGroup.
  if (builders_.size() != atomic_update_versions_.size()) {
    return Status::Corruption("unexpected CF change in AtomicGroup");
  }
  for (const auto& cfid_and_builder : builders_) {
    if (atomic_update_versions_.find(cfid_and_builder.first) ==
        atomic_update_versions_.end()) {
      return Status::Corruption("unexpected CF add in AtomicGroup");
    }
  }
  for (const auto& cfid_and_version : atomic_update_versions_) {
    if (builders_.find(cfid_and_version.first) == builders_.end()) {
      return Status::Corruption("unexpected CF drop in AtomicGroup");
    }
  }
  return Status::OK();
}

void VersionEditHandlerPointInTime::CheckIterationResult(
    const log::Reader& reader, Status* s) {
  // Every Version that the end of this pass builds gets a number at or above
  // this one. A smaller number in versions_ is a Version saved earlier in the
  // pass (see SetRequireAllColumnFamiliesComplete()).
  const uint64_t first_end_of_pass_version_number =
      version_set_->current_version_number_;
  TEST_SYNC_POINT(
      "VersionEditHandlerPointInTime::CheckIterationResult:BeforeBuild");
  VersionEditHandler::CheckIterationResult(reader, s);
  assert(s != nullptr);
  last_pass_appended_versions_ = false;
  if (s->ok() && require_all_cfs_complete_) {
    bool incomplete = false;
    for (auto* cfd : *(version_set_->column_family_set_)) {
      if (cfd->IsDropped()) {
        continue;
      }
      std::unordered_map<uint32_t, VersionBuilderUPtr>::const_iterator
          builder_iter = builders_.find(cfd->GetID());
      // Conditions 2 and 3 of a complete pass (see
      // SetRequireAllColumnFamiliesComplete()).
      if ((builder_iter != builders_.end() &&
           !builder_iter->second->version_builder()->ValidVersionAvailable()) ||
          versions_.find(cfd->GetID()) == versions_.end()) {
        incomplete = true;
        break;
      }
    }
    // An atomic group whose end-of-pass Versions are not all built leaves the
    // pre-group Versions (see SetRequireAllColumnFamiliesComplete()).
    if (!atomic_update_versions_.empty()) {
      incomplete = true;
    }
    // A Version from earlier in the pass is not the newest decoded state.
    for (const auto& elem : versions_) {
      if (elem.second.version->GetVersionNumber() <
          first_end_of_pass_version_number) {
        incomplete = true;
      }
    }
    if (incomplete) {
      for (const auto& elem : versions_) {
        delete elem.second.version;
      }
      versions_.clear();
      return;
    }
  }
  if (s->ok()) {
    for (auto* cfd : *(version_set_->column_family_set_)) {
      if (cfd->IsDropped()) {
        continue;
      }
      assert(cfd->initialized());
      auto v_iter = versions_.find(cfd->GetID());
      auto builder_iter = builders_.find(cfd->GetID());
      if (v_iter != versions_.end()) {
        assert(v_iter->second.version != nullptr);
        assert(builder_iter != builders_.end());

        version_set_->AppendVersion(cfd, v_iter->second.version);
        installed_version_log_numbers_[cfd->GetID()] =
            v_iter->second.log_number;
        versions_.erase(v_iter);
        // Let's clear found_files, since any files in that are part of the
        // installed Version. Any files that got obsoleted would have already
        // been moved to intermediate_files_
        builder_iter->second->version_builder()->ClearFoundFiles();
      }
    }
    last_pass_appended_versions_ = true;
  } else {
    for (const auto& elem : versions_) {
      delete elem.second.version;
    }
    versions_.clear();
  }
}

ColumnFamilyData* VersionEditHandlerPointInTime::DestroyCfAndCleanup(
    const VersionEdit& edit) {
  // This function deletes the Versions that this handler saved for the column
  // family, and the base function releases the ColumnFamilyData. ~Version()
  // reads the ColumnFamilyData when the Version holds the last reference to a
  // file, so the order matters. The right order depends on the kind of replay:
  //
  // - Replay at open. The column family has no SuperVersion yet, and the base
  //   function frees the ColumnFamilyData. So delete the saved Versions first.
  // - Catch-up of a secondary or follower. The read view that the instance
  //   published for its readers holds the SuperVersion, which keeps the
  //   ColumnFamilyData alive until after the replay. If the application has
  //   destroyed its handle, and nothing else, such as an iterator on an older
  //   SuperVersion, still references the ColumnFamilyData, the base function
  //   clears the SuperVersion pointer of the ColumnFamilyData. So call the base
  //   function first. ~Version() then finds no SuperVersion and does not
  //   request uncaching (uncache_aggressiveness) for the file. This matters
  //   because the file can be closed after the ColumnFamilyData is freed, and
  //   uncaching at the close reads the options in the ColumnFamilyData. If such
  //   a reference exists, the pointer stays set and the file is still closed
  //   with uncaching.
  uint32_t cfid = edit.GetColumnFamily();
  ColumnFamilyData* cfd =
      version_set_->GetColumnFamilySet()->GetColumnFamily(cfid);
  assert(cfd != nullptr);
  const bool has_super_version = cfd->GetSuperVersion() != nullptr;
  if (has_super_version) {
    cfd = VersionEditHandler::DestroyCfAndCleanup(edit);
  }
  if (AtomicUpdateVersionsContains(cfid)) {
    AtomicUpdateVersionsDropCf(cfid);
    if (AtomicUpdateVersionsCompleted()) {
      AtomicUpdateVersionsApply();
    }
  }
  auto v_iter = versions_.find(cfid);
  if (v_iter != versions_.end()) {
    delete v_iter->second.version;
    versions_.erase(v_iter);
  }
  installed_version_log_numbers_.erase(cfid);
  if (!has_super_version) {
    cfd = VersionEditHandler::DestroyCfAndCleanup(edit);
  }
  return cfd;
}

Status VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit(
    const VersionEdit& edit, ColumnFamilyData* cfd, bool force_create_version) {
  TEST_SYNC_POINT(
      "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
      "Begin1");
  TEST_SYNC_POINT(
      "VersionEditHandlerPointInTime::MaybeCreateVersionBeforeApplyEdit:"
      "Begin2");
  assert(cfd != nullptr);
  if (!force_create_version) {
    assert(edit.GetColumnFamily() == cfd->GetID());
  }

  bool missing_info = !version_edit_params_.HasLogNumber() ||
                      !version_edit_params_.HasNextFile() ||
                      !version_edit_params_.HasLastSequence();

  Status s;
  auto builder_iter = builders_.find(cfd->GetID());
  assert(builder_iter != builders_.end());
  VersionBuilder* builder = builder_iter->second->version_builder();
  const bool holds_point_in_time = BuilderHoldsPointInTime(cfd->GetID());
  const bool valid_pit_before_edit = builder->ValidVersionAvailable();
  s = builder->Apply(&edit);
  const bool valid_pit_after_edit = builder->ValidVersionAvailable();

  // A new version will be created if:
  // 1) no error has occurred so far, and
  // 2) log_number_, next_file_number_ and last_sequence_ are known, and
  // 3) not in an AtomicGroup, and
  // 4) the builder held a point in time of the MANIFEST before the edit, and
  // 5) any of the following:
  //   a) a valid Version is available before applying the edit
  //      and a valid Version is not available after the edit.
  //   b) a valid Version is available after the edit and the
  //      caller explicitly request that a new version be created.
  if (s.ok() && !missing_info && !in_atomic_group_ && holds_point_in_time &&
      ((!valid_pit_after_edit && valid_pit_before_edit) ||
       (valid_pit_after_edit && force_create_version))) {
    // The Version to be created reflects the state *before* this edit. On a
    // negative edge (valid before, invalid after), roll the just-applied edit
    // back so the builder reflects the pre-edit state, build the Version from
    // it, then redo to restore the post-edit state and continue replay. In the
    // force case the edit is empty, so pre-edit == post-edit and no rollback is
    // needed.
    const bool negative_edge = valid_pit_before_edit && !valid_pit_after_edit;
    if (negative_edge) {
      builder->RollbackLastApply();
    }
    // `cfd->GetLogNumber()` describes exactly the state the Version about to be
    // built reflects: VersionEditHandler::ExtractInfoFromVersionEdit() applies
    // `edit`'s own log number only after this function returns, so on a
    // negative edge it is still the pre-edit value.
    const uint64_t log_number = cfd->GetLogNumber();
    const auto& mopts = cfd->GetLatestMutableCFOptions();
    auto* version = new Version(
        cfd, version_set_, version_set_->file_options_, mopts, io_tracer_,
        version_set_->current_version_number_++, epoch_number_requirement_);
    if (!trust_manifest_recovery_ && !defer_sst_file_opening_) {
      s = builder->LoadTableHandlers(
          cfd->internal_stats(), FileOpeningThreads(), false, true, mopts,
          MaxFileSizeForL0MetaPin(mopts), read_options_);
      if (!s.ok()) {
        delete version;
        if (negative_edge) {
          builder->RedoLastApply();
        }
        if (s.IsCorruption() ||
            (s.IsPathNotFound() && no_error_if_files_missing_)) {
          // This point in time cannot be recovered; skip it and continue. A
          // PathNotFound is a file the primary compacted away before this
          // handler opened it, which open_files_async makes reachable during a
          // secondary's catch-up by leaving recovery-time files unpinned until
          // the background opener reaches them. Treat it as missing rather than
          // latching the error, the same tolerance LoadTables() applies.
          s = Status::OK();
        }
        builder->CommitLastApply();
        return s;
      }
    }
    s = builder->SaveTo(version->storage_info());
    if (negative_edge) {
      builder->RedoLastApply();
    }
    if (s.ok()) {
      if (AtomicUpdateVersionsContains(cfd->GetID())) {
        AtomicUpdateVersionsPut(PointInTimeVersion{version, log_number});
        if (AtomicUpdateVersionsCompleted()) {
          AtomicUpdateVersionsApply();
        }
      } else {
        version->PrepareAppend(
            read_options_,
            !version_set_->db_options_->skip_stats_update_on_db_open);
        auto v_iter = versions_.find(cfd->GetID());
        if (v_iter != versions_.end()) {
          delete v_iter->second.version;
          v_iter->second = PointInTimeVersion{version, log_number};
        } else {
          versions_.emplace(cfd->GetID(),
                            PointInTimeVersion{version, log_number});
        }
      }
    } else {
      delete version;
    }
  }

  builder->CommitLastApply();
  return s;
}

Status VersionEditHandlerPointInTime::VerifyFile(ColumnFamilyData* cfd,
                                                 const std::string& fpath,
                                                 int level,
                                                 const FileMetaData& fmeta) {
  if (trust_manifest_recovery_ || defer_sst_file_opening_) {
    // Trust the MANIFEST: do not stat/open the file to classify it. The
    // compaction or asynchronous opener validates files later.
    return Status::OK();
  }
  return version_set_->VerifyFileMetadata(read_options_, cfd, fpath, level,
                                          fmeta);
}

Status VersionEditHandlerPointInTime::VerifyBlobFile(
    ColumnFamilyData* cfd, uint64_t blob_file_num,
    const BlobFileAddition& blob_addition) {
  if (trust_manifest_recovery_) {
    // Trust the MANIFEST: do not open the blob file to classify it.
    return Status::OK();
  }
  BlobSource* blob_source = cfd->blob_source();
  assert(blob_source);
  CacheHandleGuard<BlobFileReader> blob_file_reader;

  const BlobFileOpenInfo blob_file{blob_file_num,
                                   blob_addition.GetChecksumValue(),
                                   blob_addition.GetChecksumMethod()};
  Status s = blob_source->GetBlobFileReader(read_options_, blob_file,
                                            &blob_file_reader);
  if (!s.ok()) {
    return s;
  }
  // TODO: verify checksum
  return s;
}

Status VersionEditHandlerPointInTime::LoadTables(
    ColumnFamilyData* /*cfd*/, bool /*prefetch_index_and_filter_in_cache*/,
    bool /*is_initial_load*/) {
  return Status::OK();
}

bool VersionEditHandlerPointInTime::HasMissingFiles() const {
  for (const auto& builder : builders_) {
    if (builder.second->version_builder()->HasMissingFiles()) {
      return true;
    }
  }
  return false;
}

uint64_t VersionEditHandlerPointInTime::GetInstalledVersionLogNumber(
    uint32_t cf_id) const {
  auto iter = installed_version_log_numbers_.find(cf_id);
  if (iter == installed_version_log_numbers_.end()) {
    return 0;
  }
  return iter->second;
}

bool VersionEditHandlerPointInTime::AtomicUpdateVersionsCompleted() {
  return atomic_update_versions_missing_ == 0;
}

bool VersionEditHandlerPointInTime::AtomicUpdateVersionsContains(
    uint32_t cfid) {
  return atomic_update_versions_.find(cfid) != atomic_update_versions_.end();
}

void VersionEditHandlerPointInTime::AtomicUpdateVersionsDropCf(uint32_t cfid) {
  assert(!AtomicUpdateVersionsCompleted());
  auto atomic_update_versions_iter = atomic_update_versions_.find(cfid);
  assert(atomic_update_versions_iter != atomic_update_versions_.end());
  if (atomic_update_versions_iter->second.version == nullptr) {
    atomic_update_versions_missing_--;
  } else {
    delete atomic_update_versions_iter->second.version;
  }
  atomic_update_versions_.erase(atomic_update_versions_iter);
}

void VersionEditHandlerPointInTime::AtomicUpdateVersionsPut(
    PointInTimeVersion pit_version) {
  assert(!AtomicUpdateVersionsCompleted());
  assert(pit_version.version != nullptr);
  auto atomic_update_versions_iter =
      atomic_update_versions_.find(pit_version.version->cfd()->GetID());
  assert(atomic_update_versions_iter != atomic_update_versions_.end());
  if (atomic_update_versions_iter->second.version == nullptr) {
    atomic_update_versions_missing_--;
  } else {
    delete atomic_update_versions_iter->second.version;
  }
  atomic_update_versions_iter->second = pit_version;
}

void VersionEditHandlerPointInTime::AtomicUpdateVersionsApply() {
  assert(AtomicUpdateVersionsCompleted());
  for (const auto& cfid_and_version : atomic_update_versions_) {
    uint32_t cfid = cfid_and_version.first;
    const PointInTimeVersion& pit_version = cfid_and_version.second;
    assert(pit_version.version != nullptr);
    pit_version.version->PrepareAppend(
        read_options_,
        !version_set_->db_options_->skip_stats_update_on_db_open);
    auto versions_iter = versions_.find(cfid);
    if (versions_iter != versions_.end()) {
      delete versions_iter->second.version;
      versions_iter->second = pit_version;
    } else {
      versions_.emplace(cfid, pit_version);
    }
  }
  atomic_update_versions_.clear();
}

Status ManifestTailer::Initialize() {
  if (Mode::kRecovery == mode_) {
    return VersionEditHandler::Initialize();
  }
  assert(Mode::kCatchUp == mode_);
  Status s;
  if (!initialized_) {
    ColumnFamilySet* cfd_set = version_set_->GetColumnFamilySet();
    assert(cfd_set);
    ColumnFamilyData* default_cfd = cfd_set->GetDefault();
    assert(default_cfd);
    auto builder_iter = builders_.find(default_cfd->GetID());
    assert(builder_iter != builders_.end());

    Version* dummy_version = default_cfd->dummy_versions();
    assert(dummy_version);
    Version* base_version = dummy_version->Next();
    assert(base_version);
    VersionBuilderUPtr new_builder(new BaseReferencedVersionBuilder(
        default_cfd, base_version, this, track_found_and_missing_files_,
        allow_incomplete_valid_version_));
    builder_iter->second = std::move(new_builder);
    AwaitFileList(default_cfd->GetID());

    initialized_ = true;
  }
  return s;
}

Status ManifestTailer::ApplyVersionEdit(VersionEdit& edit,
                                        ColumnFamilyData** cfd) {
  // RocksDB writes the DB ID in the first record of each MANIFEST while
  // write_dbid_to_manifest is true. Catch-up switches to a new MANIFEST when
  // CURRENT names another file, and it decides this from the file name alone.
  // So the new MANIFEST can belong to another DB, for example one that was
  // destroyed and created again at the same path, and its records do not
  // continue the Versions that this instance built. Recovery at open sets the
  // DB ID that this check compares with, so the check runs only in catch-up
  // mode, and only when the MANIFEST that the instance opened had a DB ID.
  if (Mode::kCatchUp == mode_ && edit.HasDbId() &&
      version_edit_params_.HasDbId() &&
      edit.GetDbId() != version_edit_params_.GetDbId()) {
    return Status::Corruption(
        "MANIFEST record has DB ID " + edit.GetDbId() +
        ", but this instance opened DB ID " + version_edit_params_.GetDbId() +
        ". The DB at this path was possibly created again. Reopen this "
        "instance.");
  }
  // A new MANIFEST can restate a lower last sequence number than the previous
  // one: after a restore from an older copy, or when a new MANIFEST replaces
  // one whose last write failed. After a restore, a secondary can keep
  // returning writes that it replayed from a WAL and that the copy does not
  // have, because catch-up does not lower log numbers and so keeps their
  // memtables. Compare with the previous MANIFEST, not with this instance: a
  // secondary that replays WALs is normally ahead of the last MANIFEST write.
  if (last_sequence_from_previous_manifest_ && edit.HasLastSequence() &&
      version_edit_params_.HasLastSequence() &&
      edit.GetLastSequence() < version_edit_params_.GetLastSequence()) {
    ROCKS_LOG_WARN(version_set_->db_options()->info_log,
                   "MANIFEST #%" PRIu64
                   " restates last sequence number %" PRIu64
                   ", lower than %" PRIu64
                   " in the previous MANIFEST. If the DB was restored from an "
                   "older copy, writes that this instance replayed from a WAL "
                   "and that the copy does not have can stay visible until "
                   "this instance is reopened.",
                   version_set_->manifest_file_number(), edit.GetLastSequence(),
                   version_edit_params_.GetLastSequence());
  }
  Status s = VersionEditHandler::ApplyVersionEdit(edit, cfd);
  if (s.ok()) {
    assert(cfd);
    if (*cfd) {
      cfds_changed_.insert(*cfd);
      // VersionSet::WriteCurrentStateToManifest() lists a column family's
      // files in the first record for it that sets a log number.
      if (!edit.IsColumnFamilyAdd() && edit.HasLogNumber()) {
        cfs_awaiting_file_list_.erase((*cfd)->GetID());
      }
    }
    // The snapshot that opens a MANIFEST sets no next file number, and every
    // record after it does. The snapshot leaves out only dropped column
    // families, so the ones it did not add again never get a file list.
    if (edit.HasNextFile()) {
      for (uint32_t cf_id : cfs_awaiting_from_previous_manifest_) {
        cfs_awaiting_file_list_.erase(cf_id);
      }
      cfs_awaiting_from_previous_manifest_.clear();
      cfs_left_out_of_manifest_.insert(cfs_not_yet_in_manifest_.begin(),
                                       cfs_not_yet_in_manifest_.end());
      cfs_not_yet_in_manifest_.clear();
    }
  }
  return s;
}

Status ManifestTailer::OnColumnFamilyAdd(VersionEdit& edit,
                                         ColumnFamilyData** cfd) {
  if (Mode::kRecovery == mode_) {
    return VersionEditHandler::OnColumnFamilyAdd(edit, cfd);
  }
  assert(Mode::kCatchUp == mode_);
  ColumnFamilySet* cfd_set = version_set_->GetColumnFamilySet();
  assert(cfd_set);
  ColumnFamilyData* tmp_cfd = cfd_set->GetColumnFamily(edit.GetColumnFamily());
  assert(cfd);
  *cfd = tmp_cfd;
  if (!tmp_cfd) {
    // For now, ignore new column families created after Recover() succeeds.
    return Status::OK();
  }
  auto builder_iter = builders_.find(edit.GetColumnFamily());
  assert(builder_iter != builders_.end());

  Version* dummy_version = tmp_cfd->dummy_versions();
  assert(dummy_version);
  Version* base_version = dummy_version->Next();
  assert(base_version);
  VersionBuilderUPtr new_builder(new BaseReferencedVersionBuilder(
      tmp_cfd, base_version, this, track_found_and_missing_files_));
  builder_iter->second = std::move(new_builder);
  AwaitFileList(tmp_cfd->GetID());

#ifndef NDEBUG
  auto version_iter = versions_.find(edit.GetColumnFamily());
  assert(version_iter == versions_.end());
#endif  // !NDEBUG
  return Status::OK();
}

void ManifestTailer::AwaitFileList(uint32_t cf_id) {
  cfs_awaiting_file_list_.insert(cf_id);
  cfs_awaiting_from_previous_manifest_.erase(cf_id);
  cfs_not_yet_in_manifest_.erase(cf_id);
}

bool ManifestTailer::NewestStateHasMissingFiles() {
  for (const auto& builder : builders_) {
    if (cfs_left_out_of_manifest_.count(builder.first) == 0 &&
        !builder.second->version_builder()->ValidVersionAvailable()) {
      return true;
    }
  }
  return false;
}

void ManifestTailer::CheckIterationResult(const log::Reader& reader,
                                          Status* s) {
  VersionEditHandlerPointInTime::CheckIterationResult(reader, s);
  assert(s);
  if (s->ok()) {
    if (Mode::kRecovery == mode_) {
      if (defer_sst_file_opening_) {
        // Deferred verification treats each added SST as found. Discard files
        // also deleted during initial replay so they are not reported as
        // obsolete files from a later catch-up.
        GetAndClearIntermediateFiles();
      }
      defer_sst_file_opening_ = false;
      mode_ = Mode::kCatchUp;
    } else {
      assert(Mode::kCatchUp == mode_);
    }
  }
}

void ManifestTailer::AddPendingFileNumbers(
    UnorderedSet<uint64_t>* numbers) const {
  for (const auto& builder : builders_) {
    builder.second->version_builder()->AddAddedFileNumbers(numbers);
  }
  AddHeldUnitFileNumbers(numbers);
}

void VersionEditHandlerBase::AddHeldUnitFileNumbers(
    UnorderedSet<uint64_t>* numbers) const {
  for (const HeldUnit& unit : held_units_) {
    for (const VersionEdit& edit : unit.edits) {
      for (const auto& level_and_file : edit.GetNewFiles()) {
        numbers->insert(level_and_file.second.fd.GetNumber());
      }
    }
  }
}

std::vector<std::string> ManifestTailer::GetAndClearIntermediateFiles() {
  std::vector<std::string> res;
  for (const auto& builder : builders_) {
    std::vector<std::string> files =
        builder.second->version_builder()->GetAndClearIntermediateFiles();
    res.insert(res.end(), std::make_move_iterator(files.begin()),
               std::make_move_iterator(files.end()));
  }
  return res;
}

Status ManifestTailer::VerifyFile(ColumnFamilyData* cfd,
                                  const std::string& fpath, int level,
                                  const FileMetaData& fmeta) {
  Status s =
      VersionEditHandlerPointInTime::VerifyFile(cfd, fpath, level, fmeta);
  // TODO: Open file or create hard link to prevent the file from being
  // deleted.
  return s;
}

void DumpManifestHandler::CheckIterationResult(const log::Reader& reader,
                                               Status* s) {
  VersionEditHandler::CheckIterationResult(reader, s);
  if (!s->ok()) {
    fprintf(stdout, "%s\n", s->ToString().c_str());
    return;
  }
  assert(cf_to_cmp_names_);
  for (auto* cfd : *(version_set_->column_family_set_)) {
    fprintf(stdout,
            "--------------- Column family \"%s\"  (ID %" PRIu32
            ") --------------\n",
            cfd->GetName().c_str(), cfd->GetID());
    fprintf(stdout, "log number: %" PRIu64 "\n", cfd->GetLogNumber());
    auto it = cf_to_cmp_names_->find(cfd->GetID());
    if (it != cf_to_cmp_names_->end()) {
      fprintf(stdout,
              "comparator: <%s>, but the comparator object is not available.\n",
              it->second.c_str());
    } else {
      fprintf(stdout, "comparator: %s\n", cfd->user_comparator()->Name());
    }
    assert(cfd->current());

    // Print out DebugStrings. Can include non-terminating null characters.
    fwrite(cfd->current()->DebugString(hex_).data(), sizeof(char),
           cfd->current()->DebugString(hex_).size(), stdout);

    fprintf(stdout,
            "By default, manifest file dump prints LSM trees as if %d levels "
            "were configured, "
            "which is not necessarily true for the column family (CF) this "
            "manifest is associated with. "
            "Please consult other DB files, such as the OPTIONS file, to "
            "confirm.\n",
            cfd->ioptions().num_levels);
  }
  fprintf(stdout,
          "next_file_number %" PRIu64 " last_sequence %" PRIu64
          "  prev_log_number %" PRIu64 " max_column_family %" PRIu32
          " min_log_number_to_keep %" PRIu64 "\n",
          version_set_->current_next_file_number(),
          version_set_->LastSequence(), version_set_->prev_log_number(),
          version_set_->column_family_set_->GetMaxColumnFamily(),
          version_set_->min_log_number_to_keep());
}

}  // namespace ROCKSDB_NAMESPACE
