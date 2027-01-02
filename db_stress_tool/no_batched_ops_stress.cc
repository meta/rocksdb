//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <atomic>
#include <string>

#include "db/dbformat.h"
#include "db_stress_tool/db_stress_listener.h"
#include "db_stress_tool/db_stress_shared_state.h"
#include "rocksdb/status.h"
#include "rocksdb/wide_columns.h"
#ifdef GFLAGS
#include <algorithm>
#include <cinttypes>
#include <deque>
#include <optional>
#include <set>
#include <sstream>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/wide/wide_columns_helper.h"
#include "db_stress_tool/db_stress_common.h"
#include "db_stress_tool/db_stress_stat.h"
#include "monitoring/thread_status_util.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/fault_injection_fs.h"

namespace ROCKSDB_NAMESPACE {
namespace {

constexpr int kCfLifecycleOptionsFault = 1;
constexpr int kCfLifecycleManifestFault = 2;
constexpr int kExpectedCfLifecycleFaultExitCode = 86;

// Finds a run of overwriteable keys strictly inside `file`'s key span, stopping
// at `desired_width` keys. Runs shorter than two keys are not worth replacing
// and are skipped. Returns the run as a half-open [begin, limit) key range, or
// `nullopt` if the file has no such run.
std::optional<std::pair<int64_t, int64_t>> FindOverwriteableRunInFile(
    const SstFileMetaData& file, SharedState* shared, uint64_t max_key,
    uint64_t desired_width) {
  uint64_t smallest_key = 0;
  uint64_t largest_key = 0;
  if (!GetIntVal(file.smallestkey, &smallest_key) ||
      !GetIntVal(file.largestkey, &largest_key) || smallest_key >= max_key) {
    return std::nullopt;
  }

  const uint64_t search_limit = std::min(largest_key, max_key);
  uint64_t run_begin = 0;
  uint64_t run_size = 0;
  for (uint64_t key = smallest_key + 1; key < search_limit; ++key) {
    if (!shared->AllowsOverwrite(static_cast<int64_t>(key))) {
      if (run_size >= 2) {
        return std::make_pair(static_cast<int64_t>(run_begin),
                              static_cast<int64_t>(key));
      }
      run_size = 0;
      continue;
    }
    if (run_size == 0) {
      run_begin = key;
    }
    ++run_size;
    if (run_size == desired_width) {
      return std::make_pair(static_cast<int64_t>(run_begin),
                            static_cast<int64_t>(key + 1));
    }
  }
  if (run_size >= 2) {
    return std::make_pair(static_cast<int64_t>(run_begin),
                          static_cast<int64_t>(run_begin + run_size));
  }
  return std::nullopt;
}

std::optional<std::pair<int64_t, int64_t>> PickAtomicReplaceRange(
    ThreadState* thread, DB* db, ColumnFamilyHandle* column_family,
    SharedState* shared) {
  ColumnFamilyMetaData metadata;
  db->GetColumnFamilyMetaData(column_family, &metadata);

  std::vector<std::pair<int64_t, int64_t>> candidates;
  const uint64_t max_key = static_cast<uint64_t>(shared->GetMaxKey());
  const uint64_t desired_width =
      static_cast<uint64_t>(FLAGS_ingest_external_file_width);
  for (const auto& level : metadata.levels) {
    for (const auto& file : level.files) {
      std::optional<std::pair<int64_t, int64_t>> candidate =
          FindOverwriteableRunInFile(file, shared, max_key, desired_width);
      if (candidate.has_value()) {
        candidates.push_back(*candidate);
      }
    }
  }

  if (candidates.empty()) {
    return std::nullopt;
  }
  return candidates[thread->rand.Uniform(static_cast<int>(candidates.size()))];
}

bool IsRetryableAtomicReplaceError(const Status& status) {
  return status.IsTryAgain() ||
         (status.IsInvalidArgument() &&
          status.ToString().find(
              "Atomic replace range overlaps with pending compaction") !=
              std::string::npos);
}

// The read-your-own-write check in TestMultiGet() and TestMultiGetEntity()
// adds random writes to a transaction, reads, and then rolls the transaction
// back. With the WRITE_UNPREPARED write policy and a nonzero
// --txn_write_batch_flush_threshold, these writes and the rollback write to the
// DB. An object of this class covers one such write or rollback:
// - It sets the thread operation to OP_UNKNOWN. The caller runs under
//   OP_MULTIGET or OP_MULTIGETENTITY, and the env wrapper then expects every IO
//   on this thread to be a read of that kind.
// - It turns off injected write faults on this thread. The check tests reads,
//   and without the flush threshold these writes do no IO at all, so no fault
//   coverage is lost.
// The destructor restores the thread operation and turns write faults back on
// without reading the earlier state, because OperateDb() keeps the write fault
// types turned on between operations.
// If a thread has no fault context of a type, turning it on does nothing.
class ScopedReadYourOwnWriteTxnWrite {
 public:
  explicit ScopedReadYourOwnWriteTxnWrite(FaultInjectionTestFS* fault_fs)
      : fault_fs_(fault_fs),
        saved_thread_op_(ThreadStatusUtil::GetThreadOperation()) {
    ThreadStatusUtil::SetThreadOperation(
        ThreadStatus::OperationType::OP_UNKNOWN);
    if (fault_fs_) {
      fault_fs_->DisableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
      fault_fs_->DisableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataWrite);
    }
  }
  ~ScopedReadYourOwnWriteTxnWrite() {
    if (fault_fs_) {
      fault_fs_->EnableThreadLocalErrorInjection(FaultInjectionIOType::kWrite);
      fault_fs_->EnableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataWrite);
    }
    ThreadStatusUtil::SetThreadOperation(saved_thread_op_);
  }
  ScopedReadYourOwnWriteTxnWrite(const ScopedReadYourOwnWriteTxnWrite&) =
      delete;
  ScopedReadYourOwnWriteTxnWrite& operator=(
      const ScopedReadYourOwnWriteTxnWrite&) = delete;
  ScopedReadYourOwnWriteTxnWrite(ScopedReadYourOwnWriteTxnWrite&&) = delete;
  ScopedReadYourOwnWriteTxnWrite& operator=(ScopedReadYourOwnWriteTxnWrite&&) =
      delete;

 private:
  FaultInjectionTestFS* const fault_fs_;
  const ThreadStatus::OperationType saved_thread_op_;
};
}  // namespace

class NonBatchedOpsStressTest : public StressTest {
 public:
  NonBatchedOpsStressTest(int db_index, const std::string& db_path,
                          const std::string& ev_path,
                          const std::string& sec_path)
      : StressTest(db_index, db_path, ev_path, sec_path) {}

  ~NonBatchedOpsStressTest() override = default;

  void VerifyDb(ThreadState* thread) const override {
    // This `ReadOptions` is for validation purposes. Ignore
    // `FLAGS_rate_limit_user_ops` to avoid slowing any validation.
    ReadOptions options(FLAGS_verify_checksum, true);
    std::string ts_str;
    Slice ts;
    if (FLAGS_user_timestamp_size > 0) {
      ts_str = GetReadTimestamp();
      ts = ts_str;
      options.timestamp = &ts;
    }

    auto shared = thread->shared;
    const int64_t max_key = shared->GetMaxKey();
    const int64_t keys_per_thread = max_key / shared->GetNumThreads();
    int64_t start = keys_per_thread * thread->tid;
    int64_t end = start + keys_per_thread;
    uint64_t prefix_to_use =
        (FLAGS_prefix_size < 0) ? 1 : static_cast<size_t>(FLAGS_prefix_size);

    if (thread->tid == shared->GetNumThreads() - 1) {
      end = max_key;
    }

    if (FLAGS_auto_refresh_iterator_with_snapshot) {
      options.auto_refresh_iterator_with_snapshot = true;
    }

    for (size_t cf = 0; cf < column_families_.size(); ++cf) {
      if (thread->shared->HasVerificationFailedYet()) {
        break;
      }

      enum class VerificationMethod {
        kIterator,
        kGet,
        kGetEntity,
        kMultiGet,
        kMultiGetEntity,
        kGetMergeOperands,
        // Add any new items above kNumberOfMethods
        kNumberOfMethods
      };

      constexpr int num_methods =
          static_cast<int>(VerificationMethod::kNumberOfMethods);

      VerificationMethod method =
          static_cast<VerificationMethod>(thread->rand.Uniform(
              (FLAGS_user_timestamp_size > 0) ? num_methods - 1 : num_methods));

      if (method == VerificationMethod::kGetEntity && !FLAGS_use_get_entity) {
        method = VerificationMethod::kGet;
      }
      if (method == VerificationMethod::kMultiGetEntity &&
          !FLAGS_use_multi_get_entity) {
        method = VerificationMethod::kMultiGet;
      }
      if (method == VerificationMethod::kMultiGet && !FLAGS_use_multiget) {
        method = VerificationMethod::kGet;
      }
      if (method == VerificationMethod::kGetMergeOperands &&
          (!FLAGS_use_merge ||
           (FLAGS_enable_blob_files && !FLAGS_enable_blob_direct_write))) {
        // GetMergeOperands only makes sense when merge operands are being
        // generated. Blob direct write runs use it to check the raw operands
        // of blob base values. Other blob runs keep their earlier exclusion,
        // which this test does not revisit.
        method = VerificationMethod::kGet;
      }

      if (method == VerificationMethod::kIterator) {
        std::unique_ptr<ManagedSnapshot> snapshot = nullptr;
        if (options.auto_refresh_iterator_with_snapshot) {
          snapshot = std::make_unique<ManagedSnapshot>(db_);
          options.snapshot = snapshot->snapshot();
        }

        std::unique_ptr<Iterator> iter(
            db_->NewIterator(options, column_families_[cf]));

        std::string seek_key = Key(start);
        iter->Seek(seek_key);

        Slice prefix(seek_key.data(), prefix_to_use);

        for (int64_t i = start; i < end; ++i) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          const std::string key = Key(i);
          const Slice k(key);
          const Slice pfx(key.data(), prefix_to_use);

          // Reseek when the prefix changes
          if (prefix_to_use > 0 && prefix.compare(pfx) != 0) {
            iter->Seek(k);
            seek_key = key;
            prefix = Slice(seek_key.data(), prefix_to_use);
          }

          Status s = iter->status();

          std::string from_db;

          if (iter->Valid()) {
            const int diff = iter->key().compare(k);

            if (diff > 0) {
              s = Status::NotFound();
            } else if (diff == 0) {
              if (!VerifyWideColumns(iter->value(), iter->columns())) {
                VerificationAbort(shared, static_cast<int>(cf), i,
                                  iter->value(), iter->columns());
              }

              from_db = iter->value().ToString();
              iter->Next();
            } else {
              assert(diff < 0);

              VerificationAbort(shared, "An out of range key was found",
                                static_cast<int>(cf), i);
            }
          } else {
            // The iterator found no value for the key in question, so do not
            // move to the next item in the iterator
            s = Status::NotFound();
          }

          VerifyOrSyncValue(static_cast<int>(cf), i, options, shared, from_db,
                            /* msg_prefix */ "Iterator verification", s);

          if (!from_db.empty()) {
            PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i),
                          from_db.data(), from_db.size());
          }
        }

        if (options.auto_refresh_iterator_with_snapshot) {
          options.snapshot = nullptr;
        }
      } else if (method == VerificationMethod::kGet) {
        for (int64_t i = start; i < end; ++i) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          const std::string key = Key(i);
          std::string from_db;

          Status s =
              DbStressGet(db_, options, column_families_[cf], key, &from_db);

          VerifyOrSyncValue(static_cast<int>(cf), i, options, shared, from_db,
                            /* msg_prefix */ "Get verification", s);

          if (!from_db.empty()) {
            PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i),
                          from_db.data(), from_db.size());
          }
        }

        if (secondary_db_) {
          assert(secondary_cfhs_.size() == column_families_.size());
          // We are going to read in the expected values before catching the
          // secondary up to the primary. This sets the lower bound of the
          // acceptable values that can be returned from the secondary. After
          // each Get() to the secondary, we are going to read in the expected
          // value again to determine the upper bound. As long as the returned
          // value from Get() is within these bounds, we consider that okay. The
          // lower bound will always be moving forwards anyways as
          // TryCatchUpWithPrimary() gets called.
          std::vector<ExpectedValue> pre_read_expected_values;
          for (int64_t i = start; i < end; ++i) {
            pre_read_expected_values.push_back(
                shared->Get(static_cast<int>(cf), i));
          }

          if (FLAGS_disable_wal) {
            // The secondary relies on the WAL to be able to catch up with the
            // primary's memtable changes. If there is no WAL, before
            // verification we should make sure the changes are reflected in the
            // SST files
            Status memtable_flush_status =
                db_->Flush(FlushOptions(), column_families_[cf]);
            if (!memtable_flush_status.ok()) {
              if (IsErrorInjectedAndRetryable(memtable_flush_status)) {
                fprintf(stdout,
                        "Skipping secondary verification because error was "
                        "injected into memtable flush\n");
                continue;
              }
              VerificationAbort(shared,
                                "Failed to flush primary's memtables before "
                                "secondary verification");
            }
          } else if (FLAGS_manual_wal_flush_one_in > 0) {
            // RocksDB maintains internal buffers of WAL data when
            // manual_wal_flush is used. The secondary can read the WAL to catch
            // up with the primary's memtable changes, but these changes need to
            // be flushed first.
            Status flush_wal_status = db_->FlushWAL(/*sync=*/true);
            if (!flush_wal_status.ok()) {
              if (IsErrorInjectedAndRetryable(flush_wal_status)) {
                fprintf(stdout,
                        "Skipping secondary verification because error was "
                        "injected into WAL flush\n");
                continue;
              }
              VerificationAbort(shared,
                                "Failed to flush primary's WAL before "
                                "secondary verification");
            }
          }

          // The catch-up and the reads below check the secondary, so they
          // run without injected read errors.
          ScopedReadErrorInjectionOff no_read_errors(
              db_fault_injection_fs_.get());
          Status s = secondary_db_->TryCatchUpWithPrimary();
#ifndef NDEBUG
          uint64_t manifest_num =
              static_cast_with_check<DBImpl>(secondary_db_.get())
                  ->TEST_Current_Manifest_FileNo();
#else
          uint64_t manifest_num = 0;
#endif

          if (!s.ok()) {
            VerificationAbort(
                shared,
                "Secondary failed to catch up to the primary: " + s.ToString());
          }

          ManagedSnapshot secondary_snapshot(secondary_db_.get());
          if (secondary_snapshot.snapshot() == nullptr) {
            VerificationAbort(shared, "Secondary failed to acquire a snapshot");
            continue;
          }
          ReadOptions secondary_options = options;
          secondary_options.snapshot = secondary_snapshot.snapshot();

          for (int64_t i = start; i < end; ++i) {
            if (thread->shared->HasVerificationFailedYet()) {
              break;
            }

            const std::string key = Key(i);
            std::string from_db;

            s = DbStressGet(secondary_db_.get(), secondary_options,
                            secondary_cfhs_[cf], key, &from_db);

            // Also exercise the lazy wide-column read path on the secondary
            // (self-checks lazy vs eager on the secondary, read at latest). A
            // no-op unless the lazy API is enabled (open_files == -1, no
            // UDT/txn) and sampled.
            MaybeTestGetEntityLazy(thread, ReadOptions(), secondary_cfhs_[cf],
                                   key, /*eager_reference=*/nullptr,
                                   secondary_db_.get());

            assert(!pre_read_expected_values.empty() &&
                   static_cast<size_t>(i - start) <
                       pre_read_expected_values.size());
            VerifyValueRange(
                static_cast<int>(cf), i, secondary_options, shared, from_db,
                /* msg_prefix */ "Secondary get verification, manifest: " +
                    std::to_string(manifest_num),
                s, pre_read_expected_values[i - start]);
          }
        }
      } else if (method == VerificationMethod::kGetEntity) {
        for (int64_t i = start; i < end; ++i) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          const std::string key = Key(i);
          PinnableWideColumns result;

          Status s =
              db_->GetEntity(options, column_families_[cf], key, &result);

          std::string from_db;

          if (s.ok()) {
            const WideColumns& columns = result.columns();

            if (WideColumnsHelper::HasDefaultColumn(columns)) {
              from_db = WideColumnsHelper::GetDefaultColumn(columns).ToString();
            }

            if (!VerifyWideColumns(columns)) {
              VerificationAbort(shared, static_cast<int>(cf), i, from_db,
                                columns);
            }
          }

          VerifyOrSyncValue(static_cast<int>(cf), i, options, shared, from_db,
                            /* msg_prefix */ "GetEntity verification", s);

          if (!from_db.empty()) {
            PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i),
                          from_db.data(), from_db.size());
          }
        }
      } else if (method == VerificationMethod::kMultiGet) {
        for (int64_t i = start; i < end;) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          // Keep the batch size to some reasonable value
          size_t batch_size = thread->rand.Uniform(128) + 1;
          batch_size = std::min<size_t>(batch_size, end - i);

          std::vector<std::string> key_strs(batch_size);
          std::vector<Slice> keys(batch_size);
          std::vector<PinnableSlice> values(batch_size);
          std::vector<Status> statuses(batch_size);

          for (size_t j = 0; j < batch_size; ++j) {
            key_strs[j] = Key(i + j);
            keys[j] = Slice(key_strs[j]);
          }

          DbStressMultiGet(db_, options, column_families_[cf], batch_size,
                           keys.data(), values.data(), statuses.data());

          for (size_t j = 0; j < batch_size; ++j) {
            const std::string from_db = values[j].ToString();

            VerifyOrSyncValue(static_cast<int>(cf), i + j, options, shared,
                              from_db, /* msg_prefix */ "MultiGet verification",
                              statuses[j]);

            if (!from_db.empty()) {
              PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i + j),
                            from_db.data(), from_db.size());
            }
          }

          i += batch_size;
        }
      } else if (method == VerificationMethod::kMultiGetEntity) {
        for (int64_t i = start; i < end;) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          // Keep the batch size to some reasonable value
          size_t batch_size = thread->rand.Uniform(128) + 1;
          batch_size = std::min<size_t>(batch_size, end - i);

          std::vector<std::string> key_strs(batch_size);
          std::vector<Slice> keys(batch_size);
          std::vector<PinnableWideColumns> results(batch_size);
          std::vector<Status> statuses(batch_size);

          for (size_t j = 0; j < batch_size; ++j) {
            key_strs[j] = Key(i + j);
            keys[j] = Slice(key_strs[j]);
          }

          db_->MultiGetEntity(options, column_families_[cf], batch_size,
                              keys.data(), results.data(), statuses.data());

          for (size_t j = 0; j < batch_size; ++j) {
            std::string from_db;

            if (statuses[j].ok()) {
              const WideColumns& columns = results[j].columns();

              if (WideColumnsHelper::HasDefaultColumn(columns)) {
                from_db =
                    WideColumnsHelper::GetDefaultColumn(columns).ToString();
              }

              if (!VerifyWideColumns(columns)) {
                VerificationAbort(shared, static_cast<int>(cf), i, from_db,
                                  columns);
              }
            }

            VerifyOrSyncValue(
                static_cast<int>(cf), i + j, options, shared, from_db,
                /* msg_prefix */ "MultiGetEntity verification", statuses[j]);

            if (!from_db.empty()) {
              PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i + j),
                            from_db.data(), from_db.size());
            }
          }

          i += batch_size;
        }
      } else {
        assert(method == VerificationMethod::kGetMergeOperands);

        // Start off with small size that will be increased later if necessary
        std::vector<PinnableSlice> values(4);

        GetMergeOperandsOptions merge_operands_info;
        merge_operands_info.expected_max_number_of_operands =
            static_cast<int>(values.size());

        for (int64_t i = start; i < end; ++i) {
          if (thread->shared->HasVerificationFailedYet()) {
            break;
          }

          const std::string key = Key(i);
          const Slice k(key);
          std::string from_db;
          int number_of_operands = 0;

          Status s = db_->GetMergeOperands(options, column_families_[cf], k,
                                           values.data(), &merge_operands_info,
                                           &number_of_operands);

          if (s.IsIncomplete()) {
            // Need to resize values as there are more than values.size() merge
            // operands on this key. Should only happen a few times when we
            // encounter a key that had more merge operands than any key seen so
            // far
            values.resize(number_of_operands);
            merge_operands_info.expected_max_number_of_operands =
                static_cast<int>(number_of_operands);
            s = db_->GetMergeOperands(options, column_families_[cf], k,
                                      values.data(), &merge_operands_info,
                                      &number_of_operands);
          }
          // Assumed here that GetMergeOperands always sets number_of_operand
          if (number_of_operands) {
            from_db = values[number_of_operands - 1].ToString();
          }

          VerifyOrSyncValue(static_cast<int>(cf), i, options, shared, from_db,
                            /* msg_prefix */ "GetMergeOperands verification",
                            s);

          if (!from_db.empty()) {
            PrintKeyValue(static_cast<int>(cf), static_cast<uint32_t>(i),
                          from_db.data(), from_db.size());
          }
        }
      }
    }
  }

  void ContinuouslyVerifyDb(ThreadState* thread) const override {
    // For automated crash tests, we only want to run this continous
    // verification when continuous_verification_interval > 0 and there is
    // a secondary db. This continous verification currently fails when there is
    // a secondary db during the iterator scan. The stack trace mentions
    // BlobReader/BlobSource but it may not necessarily be related to BlobDB.
    // Regardless, we only want to run this function if we are experimenting and
    // explicitly setting continuous_verification_interval.
    if (!secondary_db_ || !FLAGS_continuous_verification_interval) {
      return;
    }
    assert(secondary_db_);
    assert(!secondary_cfhs_.empty());
    Status s = secondary_db_->TryCatchUpWithPrimary();
    DB_STRESS_ASSERT_OK_MSG(s, "TryCatchUpWithPrimary failed");

    const auto checksum_column_family = [](Iterator* iter,
                                           uint32_t* checksum) -> Status {
      assert(nullptr != checksum);
      uint32_t ret = 0;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        ret = crc32c::Extend(ret, iter->key().data(), iter->key().size());
        ret = crc32c::Extend(ret, iter->value().data(), iter->value().size());
      }
      *checksum = ret;
      return iter->status();
    };

    auto* shared = thread->shared;
    assert(shared);
    const int64_t max_key = shared->GetMaxKey();
    ReadOptions read_opts(FLAGS_verify_checksum, true);
    std::string ts_str;
    Slice ts;
    if (FLAGS_user_timestamp_size > 0) {
      ts_str = GetReadTimestamp();
      ts = ts_str;
      read_opts.timestamp = &ts;
    }

    // Secondary mode does not support snapshots. This verifier reads from the
    // secondary, so ignore auto_refresh_iterator_with_snapshot here; the
    // primary iterator verification path still exercises that option.

    static Random64 rand64(shared->GetSeed());

    {
      uint32_t crc = 0;
      std::unique_ptr<Iterator> it(secondary_db_->NewIterator(read_opts));
      s = checksum_column_family(it.get(), &crc);
      if (!s.ok()) {
        fprintf(stderr, "Computing checksum of default cf: %s\n",
                s.ToString().c_str());
        assert(false);
      }
    }

    for (auto* handle : secondary_cfhs_) {
      if (thread->rand.OneInOpt(3)) {
        // Use Get()
        uint64_t key = rand64.Uniform(static_cast<uint64_t>(max_key));
        std::string key_str = Key(key);
        std::string value;
        std::string key_ts;
        s = DbStressGet(secondary_db_.get(), read_opts, handle, key_str, &value,
                        FLAGS_user_timestamp_size > 0 ? &key_ts : nullptr);
        s.PermitUncheckedError();
      } else {
        // Use range scan
        std::unique_ptr<Iterator> iter(
            secondary_db_->NewIterator(read_opts, handle));
        // Skip SeekToFirst, SeekToLast, SeekForPrev, and Prev when backward
        // scan is disabled.
        uint32_t rnd =
            (!FLAGS_test_backward_scan) ? 2 : (thread->rand.Next()) % 4;
        if (0 == rnd) {
          // SeekToFirst() + Next()*5
          read_opts.total_order_seek = true;
          iter->SeekToFirst();
          for (int i = 0; i < 5 && iter->Valid(); ++i, iter->Next()) {
          }
        } else if (1 == rnd) {
          // SeekToLast() + Prev()*5
          read_opts.total_order_seek = true;
          iter->SeekToLast();
          for (int i = 0; i < 5 && iter->Valid(); ++i, iter->Prev()) {
          }
        } else if (2 == rnd) {
          // Seek() +Next()*5
          uint64_t key = rand64.Uniform(static_cast<uint64_t>(max_key));
          std::string key_str = Key(key);
          iter->Seek(key_str);
          for (int i = 0; i < 5 && iter->Valid(); ++i, iter->Next()) {
          }
        } else {
          // SeekForPrev() + Prev()*5
          uint64_t key = rand64.Uniform(static_cast<uint64_t>(max_key));
          std::string key_str = Key(key);
          iter->SeekForPrev(key_str);
          for (int i = 0; i < 5 && iter->Valid(); ++i, iter->Prev()) {
          }
        }
      }
    }
  }

  void MaybeClearOneColumnFamily(ThreadState* thread) override {
    if (FLAGS_column_families > 1) {
      if (thread->rand.OneInOpt(FLAGS_clear_column_family_one_in)) {
        // drop column family and then create it again (can't drop default)
        int cf = thread->rand.Next() % (FLAGS_column_families - 1) + 1;
        std::string new_name =
            std::to_string(new_column_family_name_.fetch_add(1));
        {
          MutexLock l(thread->shared->GetMutex());
          fprintf(
              stdout,
              "[CF %d] Dropping and recreating column family. new name: %s\n",
              cf, new_name.c_str());
        }
        thread->shared->LockColumnFamily(cf);
        // Sometimes keep an iterator across the drop and the destruction of
        // the column family's handle, then seek, refresh and destroy it.
        // Iterators must keep working after both.
        std::string read_ts_str;
        Slice read_ts;
        ReadOptions dropped_cf_read_opts;
        std::unique_ptr<Iterator> dropped_cf_iter;
        if (thread->rand.OneIn(2)) {
          if (FLAGS_user_timestamp_size > 0) {
            read_ts_str = GetReadTimestamp();
            read_ts = read_ts_str;
            dropped_cf_read_opts.timestamp = &read_ts;
          }
          dropped_cf_iter.reset(
              db_->NewIterator(dropped_cf_read_opts, column_families_[cf]));
          if (thread->rand.OneIn(2)) {
            dropped_cf_iter->SeekToFirst();
          }
        }
        Status s = db_->DropColumnFamily(column_families_[cf]);
        if (!s.ok()) {
          fprintf(stderr, "dropping column family error: %s\n",
                  s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
        delete column_families_[cf];
        if (dropped_cf_iter != nullptr) {
          // Only memory safety is checked here. The status can be an injected
          // error, or NotSupported where the iterator cannot refresh.
          dropped_cf_iter->SeekToFirst();
          Status iter_s = dropped_cf_iter->Refresh();
          if (iter_s.ok()) {
            dropped_cf_iter->SeekToFirst();
            iter_s = dropped_cf_iter->status();
          }
          if (!iter_s.ok()) {
            fprintf(stdout, "[CF %d] iterator after drop: %s\n", cf,
                    iter_s.ToString().c_str());
          }
          dropped_cf_iter.reset();
        }
        if (FLAGS_test_cf_lifecycle) {
          column_families_[cf] = nullptr;
          thread->shared->ClearColumnFamily(cf);
        }

        if (FLAGS_cf_lifecycle_fault_target != 0) {
          assert(FLAGS_test_cf_lifecycle);
          assert(db_fault_injection_fs_);
          std::set<FileType> excluded = {
              kWalFile,        kDBLockFile,   kTableFile,
              kDescriptorFile, kCurrentFile,  kTempFile,
              kInfoLogFile,    kMetaDatabase, kIdentityFile,
              kOptionsFile,    kBlobFile,     kCompactionProgressFile,
          };
          if (FLAGS_cf_lifecycle_fault_target == kCfLifecycleOptionsFault) {
            excluded.erase(kTempFile);
            excluded.erase(kOptionsFile);
          } else if (FLAGS_cf_lifecycle_fault_target ==
                     kCfLifecycleManifestFault) {
            excluded.erase(kDescriptorFile);
          } else {
            assert(false);
          }
          db_fault_injection_fs_->SetFileTypesExcludedFromFaultInjection(
              excluded);
          db_fault_injection_fs_->SetThreadLocalErrorContext(
              FaultInjectionIOType::kWrite, thread->shared->GetSeed(), 1,
              false /* retryable */, false /* has_data_loss */);
          db_fault_injection_fs_->EnableThreadLocalErrorInjection(
              FaultInjectionIOType::kWrite);
        }

        ColumnFamilyHandle* replacement = nullptr;
        s = db_->CreateColumnFamily(ColumnFamilyOptions(options_), new_name,
                                    &replacement);
        if (FLAGS_cf_lifecycle_fault_target != 0) {
          const int injected_errors =
              db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
                  FaultInjectionIOType::kWrite);
          if (!s.ok() && injected_errors > 0 &&
              FaultInjectionTestFS::IsInjectedError(s)) {
            const char* target =
                FLAGS_cf_lifecycle_fault_target == kCfLifecycleOptionsFault
                    ? "options"
                    : "manifest";
            fprintf(stdout, "EXPECTED_CF_LIFECYCLE_FAULT target=%s\n", target);
            fflush(stdout);
            port::ImmediateExit(kExpectedCfLifecycleFaultExitCode);
          }
          fprintf(stderr,
                  "targeted CF lifecycle fault was not observed: target=%d "
                  "status=%s injected_errors=%d\n",
                  FLAGS_cf_lifecycle_fault_target, s.ToString().c_str(),
                  injected_errors);
          fflush(stderr);
          port::ImmediateExit(1);
        }
        if (!s.ok()) {
          fprintf(stderr, "creating column family error: %s\n",
                  s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
        column_families_[cf] = replacement;
        column_family_names_[cf] = new_name;
        if (!FLAGS_test_cf_lifecycle) {
          thread->shared->ClearColumnFamily(cf);
        }
        if (FLAGS_test_cf_lifecycle) {
          fprintf(stdout, "CF_LIFECYCLE_SUCCESS\n");
          fflush(stdout);
        }
        thread->shared->UnlockColumnFamily(cf);
      }
    }
  }

  bool ShouldAcquireMutexOnKey() const override { return true; }

  bool IsStateTracked() const override { return true; }

  void TestKeyMayExist(ThreadState* thread, const ReadOptions& read_opts,
                       const std::vector<int>& rand_column_families,
                       const std::vector<int64_t>& rand_keys) override {
    auto cfh = column_families_[rand_column_families[0]];
    std::string key_str = Key(rand_keys[0]);
    Slice key = key_str;
    std::string ignore;
    ReadOptions read_opts_copy = read_opts;

    std::string read_ts_str;
    Slice read_ts_slice;
    if (FLAGS_user_timestamp_size > 0) {
      read_ts_str = GetReadTimestamp();
      read_ts_slice = read_ts_str;
      read_opts_copy.timestamp = &read_ts_slice;
    }
    bool read_older_ts = MaybeUseOlderTimestampForPointLookup(
        thread, read_ts_str, read_ts_slice, read_opts_copy);

    const ExpectedValue pre_read_expected_value =
        thread->shared->Get(rand_column_families[0], rand_keys[0]);
    bool key_may_exist = db_->KeyMayExist(read_opts_copy, cfh, key, &ignore);
    const ExpectedValue post_read_expected_value =
        thread->shared->Get(rand_column_families[0], rand_keys[0]);

    if (!key_may_exist && !FLAGS_skip_verifydb && !read_older_ts) {
      if (ExpectedValueHelper::MustHaveExisted(pre_read_expected_value,
                                               post_read_expected_value)) {
        thread->shared->SetVerificationFailure();
        fprintf(stderr,
                "error : inconsistent values for key %s: expected state has "
                "the key, TestKeyMayExist() returns false indicating the key "
                "must not exist.\n",
                key.ToString(true).c_str());
      }
    }
  }

  Status TestGet(ThreadState* thread, const ReadOptions& read_opts,
                 const std::vector<int>& rand_column_families,
                 const std::vector<int64_t>& rand_keys) override {
    auto cfh = column_families_[rand_column_families[0]];
    std::string key_str = Key(rand_keys[0]);
    Slice key = key_str;
    std::string from_db;

    ReadOptions read_opts_copy = read_opts;
    std::string read_ts_str;
    Slice read_ts_slice;
    if (FLAGS_user_timestamp_size > 0) {
      read_ts_str = GetReadTimestamp();
      read_ts_slice = read_ts_str;
      read_opts_copy.timestamp = &read_ts_slice;
    }
    bool read_older_ts = MaybeUseOlderTimestampForPointLookup(
        thread, read_ts_str, read_ts_slice, read_opts_copy);

    if (db_fault_injection_fs_) {
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kRead);
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kMetadataRead);
      SharedState::ignore_read_error = false;
    }

    const ExpectedValue pre_read_expected_value =
        thread->shared->Get(rand_column_families[0], rand_keys[0]);
    Status s = DbStressGet(db_, read_opts_copy, cfh, key, &from_db);
    const ExpectedValue post_read_expected_value =
        thread->shared->Get(rand_column_families[0], rand_keys[0]);

    int injected_error_count = 0;
    if (db_fault_injection_fs_) {
      injected_error_count = GetMinInjectedErrorCount(
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kRead),
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kMetadataRead));
      if (!SharedState::ignore_read_error && injected_error_count > 0 &&
          (s.ok() || s.IsNotFound())) {
        // Grab mutex so multiple thread don't try to print the
        // stack trace at the same time
        MutexLock l(thread->shared->GetMutex());
        fprintf(stderr, "Didn't get expected error from Get\n");
        fprintf(stderr, "Callstack that injected the fault\n");
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kMetadataRead);
        std::terminate();
      }
    }

    if (s.ok()) {
      // found case
      thread->stats.AddGets(1, 1);
      // we only have the latest expected state
      if (!FLAGS_skip_verifydb && !read_older_ts) {
        if (ExpectedValueHelper::MustHaveNotExisted(pre_read_expected_value,
                                                    post_read_expected_value)) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent values for key %s (%" PRIi64
                  "): Get returns %s, "
                  "but expected state is \"deleted\".\n",
                  key.ToString(true).c_str(), rand_keys[0],
                  StringToHex(from_db).c_str());
        }
        Slice from_db_slice(from_db);
        uint32_t value_base_from_db = GetValueBase(from_db_slice);
        if (!ExpectedValueHelper::InExpectedValueBaseRange(
                value_base_from_db, pre_read_expected_value,
                post_read_expected_value)) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent values for key %s (%" PRIi64
                  "): Get returns %s with "
                  "value base %d that falls out of expected state's value base "
                  "range.\n",
                  key.ToString(true).c_str(), rand_keys[0],
                  StringToHex(from_db).c_str(), value_base_from_db);
        }
      }
    } else if (s.IsNotFound()) {
      // not found case
      thread->stats.AddGets(1, 0);
      if (!FLAGS_skip_verifydb && !read_older_ts) {
        if (ExpectedValueHelper::MustHaveExisted(pre_read_expected_value,
                                                 post_read_expected_value)) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent values for key %s (%" PRIi64
                  "): expected state has "
                  "the key, Get() returns NotFound.\n",
                  key.ToString(true).c_str(), rand_keys[0]);
        }
      }
    } else if (!IsRetryableOperationError(injected_error_count, s)) {
      thread->shared->SetVerificationFailure();
      fprintf(stderr, "error : Get() returns %s for key: %s (%" PRIi64 ").\n",
              s.ToString().c_str(), key.ToString(true).c_str(), rand_keys[0]);
    }
    return s;
  }

  std::vector<Status> TestMultiGet(
      ThreadState* thread, const ReadOptions& read_opts,
      const std::vector<int>& rand_column_families,
      const std::vector<int64_t>& rand_keys) override {
    size_t num_keys = rand_keys.size();
    std::vector<std::string> key_str;
    std::vector<Slice> keys;
    key_str.reserve(num_keys);
    keys.reserve(num_keys);
    std::vector<PinnableSlice> values(num_keys);
    std::vector<Status> statuses(num_keys);
    // When Flags_use_txn is enabled, we also do a read your write check.
    std::unordered_map<std::string, ExpectedValue> ryw_expected_values;

    SharedState* shared = thread->shared;
    assert(shared);

    int column_family = rand_column_families[0];
    ColumnFamilyHandle* cfh = column_families_[column_family];

    bool do_consistency_check = FLAGS_check_multiget_consistency;

    ReadOptions readoptionscopy = read_opts;

    if (do_consistency_check) {
      readoptionscopy.snapshot = db_->GetSnapshot();
    }

    std::string read_ts_str;
    Slice read_ts_slice;
    MaybeUseOlderTimestampForPointLookup(thread, read_ts_str, read_ts_slice,
                                         readoptionscopy);

    readoptionscopy.rate_limiter_priority =
        FLAGS_rate_limit_user_ops ? Env::IO_USER : Env::IO_TOTAL;

    // To appease clang analyzer
    const bool use_txn = FLAGS_use_txn;

    // Create a transaction in order to write some data. The purpose is to
    // exercise WriteBatchWithIndex::MultiGetFromBatchAndDB. The transaction
    // will be rolled back once MultiGet returns.
    std::unique_ptr<Transaction> txn;
    if (use_txn) {
      // TODO(hx235): test fault injection with MultiGet() with transactions
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
      WriteOptions wo;
      if (FLAGS_rate_limit_auto_wal_flush) {
        wo.rate_limiter_priority = Env::IO_USER;
      }
      Status s = NewTxn(wo, thread, &txn);
      if (!s.ok()) {
        fprintf(stderr, "NewTxn error: %s\n", s.ToString().c_str());
        shared->SafeTerminate();
      }
    }
    for (size_t i = 0; i < num_keys; ++i) {
      uint64_t rand_key = rand_keys[i];
      key_str.emplace_back(Key(rand_key));
      keys.emplace_back(key_str.back());
      if (use_txn) {
        MaybeAddKeyToTxnForRYW(thread, column_family, rand_key, txn.get(),
                               ryw_expected_values);
      }
    }

    int injected_error_count = 0;

    if (!use_txn) {
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kMetadataRead);
        SharedState::ignore_read_error = false;
      }
      DbStressMultiGet(db_, readoptionscopy, cfh, num_keys, keys.data(),
                       values.data(), statuses.data());
      if (db_fault_injection_fs_) {
        injected_error_count = GetMinInjectedErrorCount(
            db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
                FaultInjectionIOType::kRead),
            db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
                FaultInjectionIOType::kMetadataRead));

        if (injected_error_count > 0) {
          int stat_nok_nfound = 0;
          for (const auto& s : statuses) {
            if (!s.ok() && !s.IsNotFound()) {
              stat_nok_nfound++;
            }
          }
          if (!SharedState::ignore_read_error &&
              stat_nok_nfound < injected_error_count) {
            // Grab mutex so multiple thread don't try to print the
            // stack trace at the same time
            MutexLock l(shared->GetMutex());
            fprintf(stderr, "Didn't get expected error from MultiGet. \n");
            fprintf(stderr,
                    "num_keys %zu Expected %d errors, seen at least %d\n",
                    num_keys, injected_error_count, stat_nok_nfound);
            fprintf(stderr, "Callstack that injected the fault\n");
            db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
                FaultInjectionIOType::kRead);
            db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
                FaultInjectionIOType::kMetadataRead);
            std::terminate();
          }
        }
      }
    } else {
      assert(txn);
      txn->MultiGet(readoptionscopy, cfh, num_keys, keys.data(), values.data(),
                    statuses.data());
    }

    auto ryw_check =
        [](const Slice& key, const PinnableSlice& value, const Status& s,
           const std::optional<ExpectedValue>& ryw_expected_value) -> bool {
      if (!ryw_expected_value.has_value()) {
        return true;
      }
      const ExpectedValue& expected = ryw_expected_value.value();
      char expected_value[100];
      if (s.ok() &&
          ExpectedValueHelper::MustHaveNotExisted(expected, expected)) {
        fprintf(stderr,
                "MultiGet returned value different from what was "
                "written for key %s\n",
                key.ToString(true).c_str());
        fprintf(stderr,
                "MultiGet returned ok, transaction has non-committed "
                "delete.\n");
        return false;
      } else if (s.IsNotFound() &&
                 ExpectedValueHelper::MustHaveExisted(expected, expected)) {
        fprintf(stderr,
                "MultiGet returned value different from what was "
                "written for key %s\n",
                key.ToString(true).c_str());
        fprintf(stderr,
                "MultiGet returned not found, transaction has "
                "non-committed value.\n");
        return false;
      } else if (s.ok() &&
                 ExpectedValueHelper::MustHaveExisted(expected, expected)) {
        Slice from_txn_slice(value);
        size_t sz = GenerateValue(expected.GetValueBase(), expected_value,
                                  sizeof(expected_value));
        Slice expected_value_slice(expected_value, sz);
        if (expected_value_slice.compare(from_txn_slice) == 0) {
          return true;
        }
        fprintf(stderr,
                "MultiGet returned value different from what was "
                "written for key %s\n",
                key.ToString(true /* hex */).c_str());
        fprintf(stderr, "MultiGet returned value %s\n",
                from_txn_slice.ToString(true /* hex */).c_str());
        fprintf(stderr, "Transaction has non-committed value %s\n",
                expected_value_slice.ToString(true /* hex */).c_str());
        return false;
      }
      return true;
    };

    auto check_multiget =
        [&](const Slice& key, const PinnableSlice& expected_value,
            const Status& s,
            const std::optional<ExpectedValue>& ryw_expected_value) -> bool {
      //  Temporarily disable error injection for verification
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }

      bool check_multiget_res = true;
      bool is_consistent = true;
      bool is_ryw_correct = true;

      // If test does not use transaction, the consistency check for each key
      // included check results from db `Get` and db `MultiGet` are consistent.
      // If test use transaction, after consistency check, also do a read your
      // own write check.
      Status tmp_s;
      std::string value;

      if (use_txn) {
        assert(txn);
        ThreadStatusUtil::SetThreadOperation(
            ThreadStatus::OperationType::OP_GET);
        tmp_s = txn->Get(readoptionscopy, cfh, key, &value);
        ThreadStatusUtil::SetThreadOperation(
            ThreadStatus::OperationType::OP_MULTIGET);
      } else {
        ThreadStatusUtil::SetThreadOperation(
            ThreadStatus::OperationType::OP_GET);
        tmp_s = DbStressGet(db_, readoptionscopy, cfh, key, &value);
        ThreadStatusUtil::SetThreadOperation(
            ThreadStatus::OperationType::OP_MULTIGET);
      }
      if (!tmp_s.ok() && !tmp_s.IsNotFound()) {
        if (!IsTolerableNonInjectedRemoteIOError(tmp_s)) {
          fprintf(stderr, "Get error: %s\n", tmp_s.ToString().c_str());
          is_consistent = false;
        }
      } else if (!s.ok() && tmp_s.ok()) {
        fprintf(stderr,
                "MultiGet(%d) returned different results with key %s. "
                "Snapshot Seq No: %" PRIu64 "\n",
                column_family, key.ToString(true).c_str(),
                readoptionscopy.snapshot->GetSequenceNumber());
        fprintf(stderr, "Get returned ok, MultiGet returned not found\n");
        is_consistent = false;
      } else if (s.ok() && tmp_s.IsNotFound()) {
        fprintf(stderr,
                "MultiGet(%d) returned different results with key %s. "
                "Snapshot Seq No: %" PRIu64 "\n",
                column_family, key.ToString(true).c_str(),
                readoptionscopy.snapshot->GetSequenceNumber());
        fprintf(stderr, "MultiGet returned ok, Get returned not found\n");
        is_consistent = false;
      } else if (s.ok() && value != expected_value.ToString()) {
        fprintf(stderr,
                "MultiGet(%d) returned different results with key %s. "
                "Snapshot Seq No: %" PRIu64 "\n",
                column_family, key.ToString(true).c_str(),
                readoptionscopy.snapshot->GetSequenceNumber());
        fprintf(stderr, "MultiGet returned value %s\n",
                expected_value.ToString(true).c_str());
        fprintf(stderr, "Get returned value %s\n",
                Slice(value).ToString(true /* hex */).c_str());
        is_consistent = false;
      }

      // If test uses transaction, continue to do a read your own write check.
      if (is_consistent && use_txn) {
        is_ryw_correct = ryw_check(key, expected_value, s, ryw_expected_value);
      }

      if (!is_consistent) {
        fprintf(stderr, "TestMultiGet error: is_consistent is false\n");
        thread->stats.AddErrors(1);
        check_multiget_res = false;
        // Fail fast to preserve the DB state
        shared->SetVerificationFailure();
      } else if (!is_ryw_correct) {
        fprintf(stderr, "TestMultiGet error: is_ryw_correct is false\n");
        thread->stats.AddErrors(1);
        check_multiget_res = false;
        // Fail fast to preserve the DB state
        shared->SetVerificationFailure();
      } else if (s.ok()) {
        // found case
        thread->stats.AddGets(1, 1);
      } else if (s.IsNotFound()) {
        // not found case
        thread->stats.AddGets(1, 0);
      } else if (s.IsMergeInProgress() && use_txn) {
        // With txn this is sometimes expected.
        thread->stats.AddGets(1, 1);
      } else if (!IsRetryableOperationError(injected_error_count, s)) {
        fprintf(stderr, "MultiGet error: %s\n", s.ToString().c_str());
        thread->stats.AddErrors(1);
        shared->SetVerificationFailure();
      }

      // Enable back error injection disbled for checking results
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
      return check_multiget_res;
    };

    // Consistency check
    if (do_consistency_check && injected_error_count == 0) {
      size_t num_of_keys = keys.size();
      assert(values.size() == num_of_keys);
      assert(statuses.size() == num_of_keys);
      for (size_t i = 0; i < num_of_keys; ++i) {
        bool check_result = true;
        if (use_txn) {
          std::optional<ExpectedValue> ryw_expected_value;

          const auto it = ryw_expected_values.find(key_str[i]);
          if (it != ryw_expected_values.end()) {
            ryw_expected_value = it->second;
          }

          check_result = check_multiget(keys[i], values[i], statuses[i],
                                        ryw_expected_value);
        } else {
          check_result = check_multiget(keys[i], values[i], statuses[i],
                                        std::nullopt /* ryw_expected_value */);
        }
        if (!check_result) {
          break;
        }
      }
    }

    if (readoptionscopy.snapshot) {
      db_->ReleaseSnapshot(readoptionscopy.snapshot);
    }
    if (use_txn) {
      {
        ScopedReadYourOwnWriteTxnWrite scoped_write(
            db_fault_injection_fs_.get());
        txn->Rollback().PermitUncheckedError();
      }
      // Enable back error injection disbled for transactions
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
    }
    return statuses;
  }

  void TestGetEntity(ThreadState* thread, const ReadOptions& read_opts,
                     const std::vector<int>& rand_column_families,
                     const std::vector<int64_t>& rand_keys) override {
    assert(thread);

    SharedState* const shared = thread->shared;
    assert(shared);

    assert(!rand_column_families.empty());

    const int column_family = rand_column_families[0];

    assert(column_family >= 0);
    assert(column_family < static_cast<int>(column_families_.size()));

    ColumnFamilyHandle* const cfh = column_families_[column_family];
    assert(cfh);

    assert(!rand_keys.empty());

    const int64_t key = rand_keys[0];
    const std::string key_str = Key(key);

    PinnableWideColumns columns_from_db;
    PinnableAttributeGroups attribute_groups_from_db;

    ReadOptions read_opts_copy = read_opts;
    std::string read_ts_str;
    Slice read_ts_slice;
    if (FLAGS_user_timestamp_size > 0) {
      read_ts_str = GetReadTimestamp();
      read_ts_slice = read_ts_str;
      read_opts_copy.timestamp = &read_ts_slice;
    }
    const bool read_older_ts = MaybeUseOlderTimestampForPointLookup(
        thread, read_ts_str, read_ts_slice, read_opts_copy);

    const ExpectedValue pre_read_expected_value =
        thread->shared->Get(column_family, key);

    if (db_fault_injection_fs_) {
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kRead);
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kMetadataRead);
      SharedState::ignore_read_error = false;
    }

    Status s;
    if (FLAGS_use_attribute_group) {
      attribute_groups_from_db.emplace_back(cfh);
      s = db_->GetEntity(read_opts_copy, key_str, &attribute_groups_from_db);
      if (s.ok()) {
        s = attribute_groups_from_db.back().status();
      }
    } else {
      s = db_->GetEntity(read_opts_copy, cfh, key_str, &columns_from_db);
    }

    const ExpectedValue post_read_expected_value =
        thread->shared->Get(column_family, key);

    int injected_error_count = 0;
    if (db_fault_injection_fs_) {
      injected_error_count = GetMinInjectedErrorCount(
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kRead),
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kMetadataRead));
      if (!SharedState::ignore_read_error && injected_error_count > 0 &&
          (s.ok() || s.IsNotFound())) {
        // Grab mutex so multiple thread don't try to print the
        // stack trace at the same time
        MutexLock l(thread->shared->GetMutex());
        fprintf(stderr, "Didn't get expected error from GetEntity\n");
        fprintf(stderr, "Callstack that injected the fault\n");
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kMetadataRead);
        std::terminate();
      }
    }

    if (s.ok()) {
      thread->stats.AddGets(1, 1);

      if (!FLAGS_skip_verifydb && !read_older_ts) {
        if (FLAGS_use_attribute_group) {
          assert(!attribute_groups_from_db.empty());
        }
        const WideColumns& columns =
            FLAGS_use_attribute_group
                ? attribute_groups_from_db.back().columns()
                : columns_from_db.columns();
        if (!VerifyWideColumns(columns)) {
          shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent columns returned by GetEntity for key "
                  "%s (%" PRIi64 "): %s\n",
                  StringToHex(key_str).c_str(), rand_keys[0],
                  WideColumnsToHex(columns).c_str());
        } else if (ExpectedValueHelper::MustHaveNotExisted(
                       pre_read_expected_value, post_read_expected_value)) {
          shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent values for key %s (%" PRIi64
                  "): GetEntity returns %s, "
                  "expected state does not have the key.\n",
                  StringToHex(key_str).c_str(), rand_keys[0],
                  WideColumnsToHex(columns).c_str());
        } else {
          const uint32_t value_base_from_db =
              GetValueBase(WideColumnsHelper::GetDefaultColumn(columns));
          if (!ExpectedValueHelper::InExpectedValueBaseRange(
                  value_base_from_db, pre_read_expected_value,
                  post_read_expected_value)) {
            shared->SetVerificationFailure();
            fprintf(
                stderr,
                "error : inconsistent values for key %s (%" PRIi64
                "): GetEntity returns %s "
                "with value base %d that falls out of expected state's value "
                "base range.\n",
                StringToHex(key_str).c_str(), rand_keys[0],
                WideColumnsToHex(columns).c_str(), value_base_from_db);
          }
        }
      }
    } else if (s.IsNotFound()) {
      thread->stats.AddGets(1, 0);

      if (!FLAGS_skip_verifydb && !read_older_ts) {
        if (ExpectedValueHelper::MustHaveExisted(pre_read_expected_value,
                                                 post_read_expected_value)) {
          shared->SetVerificationFailure();
          fprintf(stderr,
                  "error : inconsistent values for key %s (%" PRIi64
                  "): expected state has "
                  "the key, GetEntity returns NotFound.\n",
                  StringToHex(key_str).c_str(), rand_keys[0]);
        }
      }
    } else if (!IsRetryableOperationError(injected_error_count, s)) {
      fprintf(stderr,
              "error : GetEntity() returns %s for key: %s (%" PRIi64 ").\n",
              s.ToString().c_str(), StringToHex(key_str).c_str(), rand_keys[0]);
      thread->shared->SetVerificationFailure();
    }

    MaybeTestGetEntityLazy(thread, read_opts, cfh, key_str);
  }

  void TestMultiGetEntity(ThreadState* thread, const ReadOptions& read_opts,
                          const std::vector<int>& rand_column_families,
                          const std::vector<int64_t>& rand_keys) override {
    assert(thread);

    ManagedSnapshot snapshot_guard(db_);

    ReadOptions read_opts_copy(read_opts);
    read_opts_copy.snapshot = snapshot_guard.snapshot();

    assert(!rand_column_families.empty());

    const int column_family = rand_column_families[0];

    assert(column_family >= 0);
    assert(column_family < static_cast<int>(column_families_.size()));

    ColumnFamilyHandle* const cfh = column_families_[column_family];
    assert(cfh);

    assert(!rand_keys.empty());

    const size_t num_keys = rand_keys.size();

    std::unique_ptr<Transaction> txn;

    if (FLAGS_use_txn) {
      // TODO(hx235): test fault injection with MultiGetEntity() with
      // transactions
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
      WriteOptions write_options;
      if (FLAGS_rate_limit_auto_wal_flush) {
        write_options.rate_limiter_priority = Env::IO_USER;
      }

      const Status s = NewTxn(write_options, thread, &txn);
      if (!s.ok()) {
        fprintf(stderr, "NewTxn error: %s\n", s.ToString().c_str());
        thread->shared->SafeTerminate();
      }
    }

    std::vector<std::string> keys(num_keys);
    std::vector<Slice> key_slices(num_keys);
    std::unordered_map<std::string, ExpectedValue> ryw_expected_values;

    for (size_t i = 0; i < num_keys; ++i) {
      const int64_t key = rand_keys[i];

      keys[i] = Key(key);
      key_slices[i] = keys[i];

      if (FLAGS_use_txn) {
        MaybeAddKeyToTxnForRYW(thread, column_family, key, txn.get(),
                               ryw_expected_values);
      }
    }

    int injected_error_count = 0;

    auto verify_expected_errors = [&](auto get_status) {
      assert(db_fault_injection_fs_);
      injected_error_count = GetMinInjectedErrorCount(
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kRead),
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kMetadataRead));
      if (injected_error_count) {
        int stat_nok_nfound = 0;
        for (size_t i = 0; i < num_keys; ++i) {
          const Status& s = get_status(i);
          if (!s.ok() && !s.IsNotFound()) {
            ++stat_nok_nfound;
          }
        }

        if (!SharedState::ignore_read_error &&
            stat_nok_nfound < injected_error_count) {
          // Grab mutex so multiple threads don't try to print the
          // stack trace at the same time
          assert(thread->shared);
          MutexLock l(thread->shared->GetMutex());

          fprintf(stderr, "Didn't get expected error from MultiGetEntity\n");
          fprintf(stderr, "num_keys %zu Expected %d errors, seen %d\n",
                  num_keys, injected_error_count, stat_nok_nfound);
          fprintf(stderr, "Call stack that injected the fault\n");
          db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
              FaultInjectionIOType::kRead);
          db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
              FaultInjectionIOType::kMetadataRead);
          std::terminate();
        }
      }
    };

    auto check_results = [&](auto get_columns, auto get_status,
                             auto do_extra_check, auto call_get_entity) {
      // Temporarily disable error injection for checking results
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
      const bool check_get_entity =
          !injected_error_count && FLAGS_check_multiget_entity_consistency;
      const SequenceNumber snapshot_seq =
          read_opts_copy.snapshot != nullptr
              ? read_opts_copy.snapshot->GetSequenceNumber()
              : kMaxSequenceNumber;
      const auto format_entity_result =
          [](const Status& status, const WideColumns* entity) -> std::string {
        if (status.ok()) {
          assert(entity != nullptr);
          return WideColumnsToHex(*entity);
        }
        if (status.IsNotFound()) {
          return "not found";
        }
        return status.ToString();
      };

      for (size_t i = 0; i < num_keys; ++i) {
        const WideColumns& columns = get_columns(i);
        const Status& s = get_status(i);

        bool is_consistent = true;
        Status cmp_s;
        PinnableWideColumns cmp_result;
        bool ran_cmp_get_entity = false;
        bool ran_cmp_get = false;
        Status cmp_value_s;
        std::string cmp_value;

        if (s.ok() && !VerifyWideColumns(columns)) {
          fprintf(
              stderr,
              "error : inconsistent columns returned by MultiGetEntity for key "
              "%s: %s\n",
              StringToHex(keys[i]).c_str(), WideColumnsToHex(columns).c_str());
          is_consistent = false;
        } else if (s.ok() || s.IsNotFound()) {
          if (!do_extra_check(keys[i], columns, s)) {
            is_consistent = false;
          } else if (check_get_entity) {
            ThreadStatusUtil::SetThreadOperation(
                ThreadStatus::OperationType::OP_GETENTITY);
            cmp_s = call_get_entity(key_slices[i], &cmp_result);
            ran_cmp_get_entity = true;

            if (!cmp_s.ok() && !cmp_s.IsNotFound()) {
              if (!IsTolerableNonInjectedRemoteIOError(cmp_s)) {
                fprintf(stderr, "GetEntity error: %s\n",
                        cmp_s.ToString().c_str());
                is_consistent = false;
              }
            } else if (cmp_s.IsNotFound()) {
              if (s.ok()) {
                fprintf(
                    stderr,
                    "Inconsistent results for key %s: MultiGetEntity returned "
                    "ok, GetEntity returned not found\n",
                    StringToHex(keys[i]).c_str());
                is_consistent = false;
              }
            } else {
              DB_STRESS_ASSERT_OK(cmp_s);

              if (s.IsNotFound()) {
                fprintf(
                    stderr,
                    "Inconsistent results for key %s: MultiGetEntity returned "
                    "not found, GetEntity returned ok\n",
                    StringToHex(keys[i]).c_str());
                is_consistent = false;
              } else {
                DB_STRESS_ASSERT_OK(s);

                const WideColumns& cmp_columns = cmp_result.columns();

                if (columns != cmp_columns) {
                  fprintf(stderr,
                          "Inconsistent results for key %s: MultiGetEntity "
                          "returned "
                          "%s, GetEntity returned %s\n",
                          StringToHex(keys[i]).c_str(),
                          WideColumnsToHex(columns).c_str(),
                          WideColumnsToHex(cmp_columns).c_str());
                  is_consistent = false;
                }
              }
            }
          }
        }

        if (!is_consistent) {
          ThreadStatusUtil::SetThreadOperation(
              ThreadStatus::OperationType::OP_GET);
          cmp_value_s =
              DbStressGet(db_, read_opts_copy, cfh, key_slices[i], &cmp_value);
          ran_cmp_get = true;
          fprintf(stderr,
                  "TestMultiGetEntity mismatch details: cf=%s key=%s "
                  "batch_index=%zu snapshot_seq=%" PRIu64
                  " batch_size=%zu check_get_entity=%d use_trie_index=%d "
                  "enable_blob_direct_write=%d enable_blob_files=%d "
                  "min_blob_size=%" PRIu64
                  " read_tier=%d fill_cache=%d "
                  "verify_checksums=%d\n",
                  cfh->GetName().c_str(), StringToHex(keys[i]).c_str(), i,
                  snapshot_seq, num_keys, static_cast<int>(check_get_entity),
                  static_cast<int>(FLAGS_use_trie_index),
                  static_cast<int>(FLAGS_enable_blob_direct_write),
                  static_cast<int>(FLAGS_enable_blob_files),
                  static_cast<uint64_t>(FLAGS_min_blob_size),
                  static_cast<int>(read_opts_copy.read_tier),
                  static_cast<int>(read_opts_copy.fill_cache),
                  static_cast<int>(read_opts_copy.verify_checksums));
          fprintf(
              stderr, "  MultiGetEntity: %s verify=%s\n",
              format_entity_result(s, s.ok() ? &columns : nullptr).c_str(),
              s.ok() ? (VerifyWideColumns(columns) ? "true" : "false") : "n/a");
          if (ran_cmp_get_entity) {
            fprintf(stderr, "  GetEntity: %s verify=%s\n",
                    format_entity_result(
                        cmp_s, cmp_s.ok() ? &cmp_result.columns() : nullptr)
                        .c_str(),
                    cmp_s.ok()
                        ? (VerifyWideColumns(cmp_result.columns()) ? "true"
                                                                   : "false")
                        : "n/a");
          }
          if (ran_cmp_get) {
            if (cmp_value_s.ok()) {
              fprintf(stderr, "  Get: %s\n",
                      Slice(cmp_value).ToString(true).c_str());
            } else if (cmp_value_s.IsNotFound()) {
              fprintf(stderr, "  Get: not found\n");
            } else {
              fprintf(stderr, "  Get: %s\n", cmp_value_s.ToString().c_str());
            }
          }

          std::unordered_map<std::string, size_t> first_batch_index_by_key;
          for (size_t batch_idx = 0; batch_idx < num_keys; ++batch_idx) {
            const Status& batch_status = get_status(batch_idx);
            const WideColumns& batch_columns = get_columns(batch_idx);
            const auto [it, inserted] =
                first_batch_index_by_key.emplace(keys[batch_idx], batch_idx);
            fprintf(stderr,
                    "  batch[%zu]%s key=%s duplicate_of=%s status=%s "
                    "verify=%s\n",
                    batch_idx, batch_idx == i ? " [focus]" : "",
                    StringToHex(keys[batch_idx]).c_str(),
                    inserted ? "-" : std::to_string(it->second).c_str(),
                    batch_status.ToString().c_str(),
                    batch_status.ok()
                        ? (VerifyWideColumns(batch_columns) ? "true" : "false")
                        : "n/a");
            if (batch_status.ok()) {
              fprintf(stderr, "    columns=%s\n",
                      WideColumnsToHex(batch_columns).c_str());
            }
          }
          fprintf(stderr,
                  "TestMultiGetEntity error: results are not consistent\n");
          thread->stats.AddErrors(1);
          // Fail fast to preserve the DB state
          thread->shared->SetVerificationFailure();
          break;
        } else if (s.ok()) {
          thread->stats.AddGets(1, 1);
        } else if (s.IsNotFound()) {
          thread->stats.AddGets(1, 0);
        } else if (!IsRetryableOperationError(injected_error_count, s)) {
          fprintf(stderr, "MultiGetEntity error: %s\n", s.ToString().c_str());
          thread->stats.AddErrors(1);
          thread->shared->SetVerificationFailure();
        }
      }
      // Enable back error injection disbled for checking results
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
    };

    if (FLAGS_use_txn) {
      // Transactional/read-your-own-writes MultiGetEntity verification
      std::vector<PinnableWideColumns> results(num_keys);
      std::vector<Status> statuses(num_keys);

      assert(txn);
      txn->MultiGetEntity(read_opts_copy, cfh, num_keys, key_slices.data(),
                          results.data(), statuses.data());

      auto ryw_check = [&](const std::string& key, const WideColumns& columns,
                           const Status& s) -> bool {
        const auto it = ryw_expected_values.find(key);
        if (it == ryw_expected_values.end()) {
          return true;
        }

        const auto& ryw_expected_value = it->second;

        if (s.ok()) {
          if (ryw_expected_value.IsDeleted()) {
            fprintf(
                stderr,
                "MultiGetEntity failed the read-your-own-write check for key "
                "%s\n",
                Slice(key).ToString(true).c_str());
            fprintf(stderr,
                    "MultiGetEntity returned ok, transaction has non-committed "
                    "delete\n");
            return false;
          } else {
            const uint32_t value_base = ryw_expected_value.GetValueBase();
            char expected_value[100];
            const size_t sz = GenerateValue(value_base, expected_value,
                                            sizeof(expected_value));
            const Slice expected_slice(expected_value, sz);
            const WideColumns expected_columns =
                GenerateExpectedWideColumns(value_base, expected_slice);

            if (columns != expected_columns) {
              fprintf(
                  stderr,
                  "MultiGetEntity failed the read-your-own-write check for key "
                  "%s\n",
                  Slice(key).ToString(true).c_str());
              fprintf(stderr, "MultiGetEntity returned %s\n",
                      WideColumnsToHex(columns).c_str());
              fprintf(stderr, "Transaction has non-committed write %s\n",
                      WideColumnsToHex(expected_columns).c_str());
              return false;
            }

            return true;
          }
        }

        assert(s.IsNotFound());
        if (!ryw_expected_value.IsDeleted()) {
          fprintf(stderr,
                  "MultiGetEntity failed the read-your-own-write check for key "
                  "%s\n",
                  Slice(key).ToString(true).c_str());
          fprintf(stderr,
                  "MultiGetEntity returned not found, transaction has "
                  "non-committed write\n");
          return false;
        }

        return true;
      };

      check_results([&](size_t i) { return results[i].columns(); },
                    [&](size_t i) { return statuses[i]; }, ryw_check,
                    [&](const Slice& key, PinnableWideColumns* result) {
                      return txn->GetEntity(read_opts_copy, cfh, key, result);
                    });

      {
        ScopedReadYourOwnWriteTxnWrite scoped_write(
            db_fault_injection_fs_.get());
        txn->Rollback().PermitUncheckedError();
      }
      // Enable back error injection disbled for transactions
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
    } else if (FLAGS_use_attribute_group) {
      // AttributeGroup MultiGetEntity verification

      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kMetadataRead);
        SharedState::ignore_read_error = false;
      }

      std::vector<PinnableAttributeGroups> results;
      results.reserve(num_keys);
      for (size_t i = 0; i < num_keys; ++i) {
        PinnableAttributeGroups attribute_groups;
        attribute_groups.emplace_back(cfh);
        results.emplace_back(std::move(attribute_groups));
      }

      db_->MultiGetEntity(read_opts_copy, num_keys, key_slices.data(),
                          results.data());

      if (db_fault_injection_fs_) {
        verify_expected_errors(
            [&](size_t i) { return results[i][0].status(); });
      }

      // Compare against non-attribute-group GetEntity result
      check_results([&](size_t i) { return results[i][0].columns(); },
                    [&](size_t i) { return results[i][0].status(); },
                    [](const Slice& /* key */, const WideColumns& /* columns */,
                       const Status& /* s */) { return true; },
                    [&](const Slice& key, PinnableWideColumns* result) {
                      return db_->GetEntity(read_opts_copy, cfh, key, result);
                    });

      std::vector<EagerEntityRef> eager_refs(num_keys);
      for (size_t i = 0; i < num_keys; ++i) {
        eager_refs[i].status = results[i][0].status();
        if (eager_refs[i].status.ok()) {
          eager_refs[i].columns = &results[i][0].columns();
        }
      }
      ThreadStatusUtil::SetThreadOperation(
          ThreadStatus::OperationType::OP_MULTIGETENTITY);
      MaybeTestMultiGetEntityLazy(thread, read_opts_copy, cfh, num_keys,
                                  key_slices.data(), &eager_refs);
    } else {
      // Non-AttributeGroup MultiGetEntity verification

      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
            FaultInjectionIOType::kMetadataRead);
        SharedState::ignore_read_error = false;
      }

      std::vector<PinnableWideColumns> results(num_keys);
      std::vector<Status> statuses(num_keys);

      db_->MultiGetEntity(read_opts_copy, cfh, num_keys, key_slices.data(),
                          results.data(), statuses.data());

      if (db_fault_injection_fs_) {
        verify_expected_errors([&](size_t i) { return statuses[i]; });
      }

      check_results([&](size_t i) { return results[i].columns(); },
                    [&](size_t i) { return statuses[i]; },
                    [](const Slice& /* key */, const WideColumns& /* columns */,
                       const Status& /* s */) { return true; },
                    [&](const Slice& key, PinnableWideColumns* result) {
                      return db_->GetEntity(read_opts_copy, cfh, key, result);
                    });

      std::vector<EagerEntityRef> eager_refs(num_keys);
      for (size_t i = 0; i < num_keys; ++i) {
        eager_refs[i].status = statuses[i];
        if (statuses[i].ok()) {
          eager_refs[i].columns = &results[i].columns();
        }
      }
      ThreadStatusUtil::SetThreadOperation(
          ThreadStatus::OperationType::OP_MULTIGETENTITY);
      MaybeTestMultiGetEntityLazy(thread, read_opts_copy, cfh, num_keys,
                                  key_slices.data(), &eager_refs);
    }
  }

  Status TestPrefixScan(ThreadState* thread, const ReadOptions& read_opts,
                        const std::vector<int>& rand_column_families,
                        const std::vector<int64_t>& rand_keys) override {
    assert(!rand_column_families.empty());
    assert(!rand_keys.empty());

    ColumnFamilyHandle* const cfh = column_families_[rand_column_families[0]];
    assert(cfh);

    const std::string key = Key(rand_keys[0]);
    const Slice prefix(key.data(), FLAGS_prefix_size);

    ScanWitnessLog witness(thread, "prefix_scan");

    std::string upper_bound;
    Slice ub_slice;
    std::function<bool(const TableProperties&)> table_filter;
    ReadOptions ro_copy = read_opts;

    // Randomly test with `iterate_upper_bound` and `prefix_same_as_start`
    //
    // Get the next prefix first and then see if we want to set it to be the
    // upper bound. We'll use the next prefix in an assertion later on
    if (GetNextPrefix(prefix, &upper_bound) && thread->rand.OneIn(2)) {
      // For half of the time, set the upper bound to the next prefix
      ub_slice = Slice(upper_bound);
      ro_copy.iterate_upper_bound = &ub_slice;
      if (FLAGS_use_sqfc_for_range_queries) {
        table_filter =
            sqfc_factory_->GetTableFilterForRangeQuery(prefix, ub_slice);
        ro_copy.table_filter = &table_filter;
      }
    } else if (options_.prefix_extractor && thread->rand.OneIn(2)) {
      ro_copy.prefix_same_as_start = true;
    }

    std::string read_ts_str;
    Slice read_ts_slice;
    MaybeUseOlderTimestampForRangeScan(thread, read_ts_str, read_ts_slice,
                                       ro_copy);

    if (db_fault_injection_fs_) {
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kRead);
      db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
          FaultInjectionIOType::kMetadataRead);
      SharedState::ignore_read_error = false;
    }

    std::unique_ptr<ManagedSnapshot> snapshot = nullptr;
    if (ro_copy.snapshot == nullptr &&
        ro_copy.auto_refresh_iterator_with_snapshot) {
      snapshot = std::make_unique<ManagedSnapshot>(db_);
      ro_copy.snapshot = snapshot->snapshot();
    }
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro_copy, cfh));

    if (witness.Enabled()) {
      std::ostringstream start_oss;
      start_oss << "action=start cf=" << rand_column_families[0] << " key={"
                << FormatDiagnosticSlice(Slice(key)) << "}"
                << " prefix={" << FormatDiagnosticSlice(prefix) << "}"
                << " next_prefix={"
                << (upper_bound.empty()
                        ? "none"
                        : FormatDiagnosticSlice(Slice(upper_bound)))
                << "} read_options={"
                << FormatReadOptionsForDiagnostics(ro_copy) << "}";
      witness.Add(start_oss.str());
    }

    uint64_t count = 0;
    Status s;

    iter->Seek(prefix);
    witness.AddIteratorState("Seek", "prefix_scan", *iter,
                             !ro_copy.allow_unprepared_value);
    while (iter->Valid()) {
      // If upper or prefix bounds is specified, only keys of the target
      // prefix should show up. Otherwise, we need to manual exit the loop when
      // we see the first key that is not in the target prefix show up.
      if (ro_copy.iterate_upper_bound != nullptr ||
          ro_copy.prefix_same_as_start) {
        if (!iter->key().starts_with(prefix)) {
          witness.Add("failure=key_outside_prefix key={" +
                      FormatDiagnosticSlice(iter->key()) + "}");
          witness.Flush("prefix_scan_key_outside_prefix");
        }
        assert(iter->key().starts_with(prefix));
      } else if (!iter->key().starts_with(prefix)) {
        break;
      }
      ++count;

      // When iter_start_ts is set, iterator exposes internal keys, including
      // tombstones; however, we want to perform column validation only for
      // value-like types.
      if (ro_copy.iter_start_ts) {
        const ValueType value_type = ExtractValueType(iter->key());
        if (value_type != kTypeValue && value_type != kTypeBlobIndex &&
            value_type != kTypeWideColumnEntity) {
          iter->Next();
          witness.AddIteratorState("Next", "prefix_scan", *iter,
                                   !ro_copy.allow_unprepared_value);
          continue;
        }
      }

      if (ro_copy.allow_unprepared_value) {
        witness.AddIteratorState("PrepareValueBefore", "prefix_scan", *iter,
                                 false);
        if (!iter->PrepareValue()) {
          s = iter->status();
          witness.AddIteratorState("PrepareValueFailed", "prefix_scan", *iter,
                                   false);
          break;
        }
        witness.AddIteratorState("PrepareValue", "prefix_scan", *iter, true);
      }

      if (!VerifyWideColumns(iter->value(), iter->columns())) {
        s = Status::Corruption("Value and columns inconsistent",
                               DebugString(iter->value(), iter->columns()));
        witness.Add("failure=wide_columns_inconsistent key={" +
                    FormatDiagnosticSlice(iter->key()) +
                    "} value_size=" + std::to_string(iter->value().size()) +
                    " status=" + SanitizeDiagnosticValue(s.ToString()));
        break;
      }
      iter->Next();
      witness.AddIteratorState("Next", "prefix_scan", *iter,
                               !ro_copy.allow_unprepared_value);
    }

    if (ro_copy.iter_start_ts == nullptr) {
      if (witness.Enabled()) {
        const uint64_t expected_count =
            GetPrefixKeyCount(prefix.ToString(), upper_bound);
        if (count > expected_count) {
          std::ostringstream failure_oss;
          failure_oss << "failure=prefix_count_exceeded count=" << count
                      << " expected_count=" << expected_count;
          witness.Add(failure_oss.str());
          witness.Flush("prefix_scan_count_exceeded");
        }
        assert(count <= expected_count);
      } else {
        assert(count <= GetPrefixKeyCount(prefix.ToString(), upper_bound));
      }
    }

    if (s.ok()) {
      s = iter->status();
    }

    int injected_error_count = 0;
    if (db_fault_injection_fs_) {
      injected_error_count = GetMinInjectedErrorCount(
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kRead),
          db_fault_injection_fs_->GetAndResetInjectedThreadLocalErrorCount(
              FaultInjectionIOType::kMetadataRead));
      if (!SharedState::ignore_read_error && injected_error_count > 0 &&
          s.ok()) {
        witness.Add("failure=expected_injected_read_error_but_status_ok");
        witness.Flush("prefix_scan_missing_injected_error");
        // Grab mutex so multiple thread don't try to print the
        // stack trace at the same time
        MutexLock l(thread->shared->GetMutex());
        fprintf(stderr, "Didn't get expected error from PrefixScan\n");
        fprintf(stderr, "Callstack that injected the fault\n");
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->PrintInjectedThreadLocalErrorBacktrace(
            FaultInjectionIOType::kMetadataRead);
        std::terminate();
      }
    }

    if (s.ok()) {
      thread->stats.AddPrefixes(1, count);
    } else if (!IsRetryableOperationError(injected_error_count, s)) {
      fprintf(stderr,
              "TestPrefixScan error: %s with ReadOptions::iterate_upper_bound: "
              "%s, prefix_same_as_start: %s \n",
              s.ToString().c_str(),
              ro_copy.iterate_upper_bound
                  ? ro_copy.iterate_upper_bound->ToString(true).c_str()
                  : "nullptr",
              ro_copy.prefix_same_as_start ? "true" : "false");
      witness.Add("failure=prefix_scan_status status=" +
                  SanitizeDiagnosticValue(s.ToString()));
      witness.Flush("prefix_scan_status");
      thread->shared->SetVerificationFailure();
    }

    return s;
  }

  Status TestPut(ThreadState* thread, WriteOptions& write_opts,
                 const ReadOptions& read_opts,
                 const std::vector<int>& rand_column_families,
                 const std::vector<int64_t>& rand_keys,
                 char (&value)[100]) override {
    assert(!rand_column_families.empty());
    assert(!rand_keys.empty());

    auto shared = thread->shared;
    assert(shared);

    const int64_t max_key = shared->GetMaxKey();

    int64_t rand_key = rand_keys[0];
    int rand_column_family = rand_column_families[0];
    std::string write_ts;

    std::unique_ptr<MutexLock> lock(
        new MutexLock(shared->GetMutexForKey(rand_column_family, rand_key)));
    while (!shared->AllowsOverwrite(rand_key) &&
           (FLAGS_use_merge || shared->Exists(rand_column_family, rand_key))) {
      lock.reset();

      rand_key = thread->rand.Next() % max_key;
      rand_column_family = thread->rand.Next() % FLAGS_column_families;

      lock.reset(
          new MutexLock(shared->GetMutexForKey(rand_column_family, rand_key)));
      if (FLAGS_user_timestamp_size > 0) {
        write_ts = GetNowNanos();
      }
    }

    if (write_ts.empty() && FLAGS_user_timestamp_size) {
      write_ts = GetNowNanos();
    }

    const std::string k = Key(rand_key);

    ColumnFamilyHandle* const cfh = column_families_[rand_column_family];
    assert(cfh);

    if (FLAGS_verify_before_write) {
      // Temporarily disable error injection for preparation
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->DisableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }

      std::string from_db;
      Status s = DbStressGet(db_, read_opts, cfh, k, &from_db);
      bool res = VerifyOrSyncValue(
          rand_column_family, rand_key, read_opts, shared,
          /* msg_prefix */ "Pre-Put Get verification", from_db, s);

      // Enable back error injection disabled for preparation
      if (db_fault_injection_fs_) {
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kRead);
        db_fault_injection_fs_->EnableThreadLocalErrorInjection(
            FaultInjectionIOType::kMetadataRead);
      }
      if (!res) {
        return s;
      }
    }

    // To track the final write status
    Status s;
    // To track the initial write status
    Status initial_write_s;
    // To track whether WAL write may have succeeded during the initial failed
    // write
    bool initial_wal_write_may_succeed = true;
    bool commit_bypass_memtable = false;

    PendingExpectedValue pending_expected_value =
        shared->PreparePut(rand_column_family, rand_key);

    const uint32_t value_base = pending_expected_value.GetFinalValueBase();
    const size_t sz = GenerateValue(value_base, value, sizeof(value));
    const Slice v(value, sz);
    // With blob direct write, about half of the writes use Put() instead of
    // Merge(), so merge operands also land on large values that direct write
    // stores in blob files. The merge operator of this test keeps only the
    // newest operand, so a Put() and a Merge() of the same value give the same
    // result. The choice is made once, so a retried write repeats it.
    const bool use_merge =
        FLAGS_use_merge &&
        !(FLAGS_enable_blob_direct_write && thread->rand.OneIn(2));

    uint64_t wait_for_recover_start_time = 0;
    do {
      // In order to commit the expected state for the initial write failed with
      // injected retryable error and successful WAL write, retry the write
      // until it succeeds after the recovery finishes
      if (!s.ok() && IsErrorInjectedAndRetryable(s) &&
          initial_wal_write_may_succeed) {
        std::this_thread::sleep_for(std::chrono::microseconds(1 * 1000 * 1000));
      }
      if (FLAGS_use_put_entity_one_in > 0 &&
          (value_base % FLAGS_use_put_entity_one_in) == 0) {
        if (!FLAGS_use_txn) {
          if (FLAGS_use_attribute_group) {
            s = db_->PutEntity(write_opts, k,
                               GenerateAttributeGroups({cfh}, value_base, v));
          } else {
            s = db_->PutEntity(write_opts, cfh, k,
                               GenerateWideColumns(value_base, v));
          }
        } else {
          s = ExecuteTransaction(write_opts, thread, [&](Transaction& txn) {
            return txn.PutEntity(cfh, k, GenerateWideColumns(value_base, v));
          });
        }
      } else if (FLAGS_use_timed_put_one_in > 0 &&
                 ((value_base + kLargePrimeForCommonFactorSkew) %
                  FLAGS_use_timed_put_one_in) == 0) {
        WriteBatch wb;
        uint64_t write_unix_time = GetWriteUnixTime(thread);
        s = wb.TimedPut(cfh, k, v, write_unix_time);
        if (s.ok()) {
          s = db_->Write(write_opts, &wb);
        }
      } else if (use_merge) {
        if (!FLAGS_use_txn) {
          if (FLAGS_user_timestamp_size == 0) {
            if (FLAGS_ingest_wbwi_one_in &&
                thread->rand.OneIn(FLAGS_ingest_wbwi_one_in)) {
              auto wbwi = std::make_shared<WriteBatchWithIndex>(
                  options_.comparator, 0, /*overwrite_key=*/true);
              s = wbwi->Merge(cfh, k, v);
              if (s.ok()) {
                s = db_->IngestWriteBatchWithIndex(write_opts, wbwi);
              }
            } else {
              s = db_->Merge(write_opts, cfh, k, v);
            }
          } else {
            s = db_->Merge(write_opts, cfh, k, write_ts, v);
          }
        } else {
          s = ExecuteTransaction(write_opts, thread, [&](Transaction& txn) {
            return txn.Merge(cfh, k, v);
          });
        }
      } else {
        if (!FLAGS_use_txn) {
          if (FLAGS_user_timestamp_size == 0) {
            if (FLAGS_ingest_wbwi_one_in &&
                thread->rand.OneIn(FLAGS_ingest_wbwi_one_in)) {
              auto wbwi = std::make_shared<WriteBatchWithIndex>(
                  options_.comparator, 0, /*overwrite_key=*/true);
              s = wbwi->Put(cfh, k, v);
              if (s.ok()) {
                s = db_->IngestWriteBatchWithIndex(write_opts, wbwi);
              }
            } else {
              s = db_->Put(write_opts, cfh, k, v);
            }
          } else {
            s = db_->Put(write_opts, cfh, k, write_ts, v);
          }
        } else {
          s = ExecuteTransaction(
              write_opts, thread,
              [&](Transaction& txn) { return txn.Put(cfh, k, v); },
              &commit_bypass_memtable);
        }
      }
      UpdateIfInitialWriteFails(raw_env, s, &initial_write_s,
                                &initial_wal_write_may_succeed,
                                &wait_for_recover_start_time);

    } while (!s.ok() && IsErrorInjectedAndRetryable(s) &&
             initial_wal_write_may_succeed);

    if (IsExpectedTxnError(s)) {
      pending_expected_value.Rollback();
      return Status::OK();
    }

    if (!s.ok()) {
      pending_expected_value.Rollback();
      if (IsErrorInjectedAndRetryable(s)) {
        assert(!initial_wal_write_may_succeed);
        return s;
      }
    } else {
      PrintWriteRecoveryWaitTimeIfNeeded(
          raw_env, initial_write_s, initial_wal_write_may_succeed,
          wait_for_recover_start_time, "TestPut");
      pending_expected_value.Commit();
      thread->stats.AddBytesForWrites(1, sz);
      PrintKeyValue(rand_column_family, static_cast<uint32_t>(rand_key), value,
                    sz);
    }
    // Single write verification point (no_batched owns it): on success a
    // read-back after Commit; on failure the op status before the fail-fast.
    // No-op unless CPU-corruption verification is on.
    MaybeVerifyCpuCorruption(thread, "put", s);
    if (!s.ok()) {
      if (FLAGS_inject_error_severity == 2) {
        if (!is_db_stopped_ && s.severity() >= Status::Severity::kFatalError) {
          is_db_stopped_ = true;
        } else if (!is_db_stopped_ ||
                   s.severity() < Status::Severity::kFatalError) {
          fprintf(stderr, "put or merge error: %s\n", s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
      } else {
        fprintf(stderr, "put or merge error: %s\n", s.ToString().c_str());
        thread->shared->SafeTerminate();
      }
    }
    return s;
  }

  Status TestDelete(ThreadState* thread, WriteOptions& write_opts,
                    const std::vector<int>& rand_column_families,
                    const std::vector<int64_t>& rand_keys) override {
    int64_t rand_key = rand_keys[0];
    int rand_column_family = rand_column_families[0];
    auto shared = thread->shared;

    std::unique_ptr<MutexLock> lock(
        new MutexLock(shared->GetMutexForKey(rand_column_family, rand_key)));

    // OPERATION delete
    std::string write_ts_str = GetNowNanos();
    Slice write_ts = write_ts_str;

    std::string key_str = Key(rand_key);
    Slice key = key_str;
    auto cfh = column_families_[rand_column_family];

    // To track the final write status
    Status s;
    // To track the initial write status
    Status initial_write_s;
    // To track whether WAL write may have succeeded during the initial failed
    // write
    bool initial_wal_write_may_succeed = true;
    bool commit_bypass_memtable = false;

    // Use delete if the key may be overwritten and a single deletion
    // otherwise.
    if (shared->AllowsOverwrite(rand_key)) {
      PendingExpectedValue pending_expected_value =
          shared->PrepareDelete(rand_column_family, rand_key);

      uint64_t wait_for_recover_start_time = 0;
      do {
        // In order to commit the expected state for the initial write failed
        // with injected retryable error and successful WAL write, retry the
        // write until it succeeds after the recovery finishes
        if (!s.ok() && IsErrorInjectedAndRetryable(s) &&
            initial_wal_write_may_succeed) {
          std::this_thread::sleep_for(
              std::chrono::microseconds(1 * 1000 * 1000));
        }
        if (!FLAGS_use_txn) {
          if (FLAGS_user_timestamp_size == 0) {
            if (FLAGS_ingest_wbwi_one_in &&
                thread->rand.OneIn(FLAGS_ingest_wbwi_one_in)) {
              auto wbwi = std::make_shared<WriteBatchWithIndex>(
                  options_.comparator, 0, /*overwrite_key=*/true);
              s = wbwi->Delete(cfh, key);
              if (s.ok()) {
                s = db_->IngestWriteBatchWithIndex(write_opts, wbwi);
              }
            } else {
              s = db_->Delete(write_opts, cfh, key);
            }
          } else {
            s = db_->Delete(write_opts, cfh, key, write_ts);
          }
        } else {
          s = ExecuteTransaction(
              write_opts, thread,
              [&](Transaction& txn) { return txn.Delete(cfh, key); },
              &commit_bypass_memtable);
        }
        UpdateIfInitialWriteFails(
            raw_env, s, &initial_write_s, &initial_wal_write_may_succeed,
            &wait_for_recover_start_time, commit_bypass_memtable);
      } while (!s.ok() && IsErrorInjectedAndRetryable(s) &&
               initial_wal_write_may_succeed);

      if (IsExpectedTxnError(s)) {
        pending_expected_value.Rollback();
        return Status::OK();
      }

      if (!s.ok()) {
        pending_expected_value.Rollback();
        if (IsErrorInjectedAndRetryable(s)) {
          assert(!initial_wal_write_may_succeed);
          return s;
        }
      } else {
        PrintWriteRecoveryWaitTimeIfNeeded(
            raw_env, initial_write_s, initial_wal_write_may_succeed,
            wait_for_recover_start_time, "TestDelete");
        pending_expected_value.Commit();
        thread->stats.AddDeletes(1);
      }
      MaybeVerifyCpuCorruption(thread, "delete", s);
      if (!s.ok()) {
        if (FLAGS_inject_error_severity == 2) {
          if (!is_db_stopped_ &&
              s.severity() >= Status::Severity::kFatalError) {
            is_db_stopped_ = true;
          } else if (!is_db_stopped_ ||
                     s.severity() < Status::Severity::kFatalError) {
            fprintf(stderr, "delete error: %s\n", s.ToString().c_str());
            thread->shared->SafeTerminate();
          }
        } else {
          fprintf(stderr, "delete error: %s\n", s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
      }
    } else {
      PendingExpectedValue pending_expected_value =
          shared->PrepareSingleDelete(rand_column_family, rand_key);

      uint64_t wait_for_recover_start_time = 0;
      do {
        // In order to commit the expected state for the initial write failed
        // with injected retryable error and successful WAL write, retry the
        // write until it succeeds after the recovery finishes
        if (!s.ok() && IsErrorInjectedAndRetryable(s) &&
            initial_wal_write_may_succeed) {
          std::this_thread::sleep_for(
              std::chrono::microseconds(1 * 1000 * 1000));
        }
        if (!FLAGS_use_txn) {
          if (FLAGS_user_timestamp_size == 0) {
            if (FLAGS_ingest_wbwi_one_in &&
                thread->rand.OneIn(FLAGS_ingest_wbwi_one_in)) {
              auto wbwi = std::make_shared<WriteBatchWithIndex>(
                  options_.comparator, 0, /*overwrite_key=*/true);
              s = wbwi->SingleDelete(cfh, key);
              if (s.ok()) {
                s = db_->IngestWriteBatchWithIndex(write_opts, wbwi);
              }
            } else {
              s = db_->SingleDelete(write_opts, cfh, key);
            }
          } else {
            s = db_->SingleDelete(write_opts, cfh, key, write_ts);
          }
        } else {
          s = ExecuteTransaction(
              write_opts, thread,
              [&](Transaction& txn) { return txn.SingleDelete(cfh, key); },
              &commit_bypass_memtable);
        }
        UpdateIfInitialWriteFails(
            raw_env, s, &initial_write_s, &initial_wal_write_may_succeed,
            &wait_for_recover_start_time, commit_bypass_memtable);
      } while (!s.ok() && IsErrorInjectedAndRetryable(s) &&
               initial_wal_write_may_succeed);

      if (IsExpectedTxnError(s)) {
        pending_expected_value.Rollback();
        return Status::OK();
      }

      if (!s.ok()) {
        pending_expected_value.Rollback();
        if (IsErrorInjectedAndRetryable(s)) {
          assert(!initial_wal_write_may_succeed);
          return s;
        }
      } else {
        PrintWriteRecoveryWaitTimeIfNeeded(
            raw_env, initial_write_s, initial_wal_write_may_succeed,
            wait_for_recover_start_time, "TestDelete");
        pending_expected_value.Commit();
        thread->stats.AddSingleDeletes(1);
      }
      MaybeVerifyCpuCorruption(thread, "singledelete", s);
      if (!s.ok()) {
        if (FLAGS_inject_error_severity == 2) {
          if (!is_db_stopped_ &&
              s.severity() >= Status::Severity::kFatalError) {
            is_db_stopped_ = true;
          } else if (!is_db_stopped_ ||
                     s.severity() < Status::Severity::kFatalError) {
            fprintf(stderr, "single delete error: %s\n", s.ToString().c_str());
            thread->shared->SafeTerminate();
          }
        } else {
          fprintf(stderr, "single delete error: %s\n", s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
      }
    }
    return s;
  }

  Status TestDeleteRange(ThreadState* thread, WriteOptions& write_opts,
                         const std::vector<int>& rand_column_families,
                         const std::vector<int64_t>& rand_keys) override {
    // OPERATION delete range
    std::vector<std::unique_ptr<MutexLock>> range_locks;
    // delete range does not respect disallowed overwrites. the keys for
    // which overwrites are disallowed are randomly distributed so it
    // could be expensive to find a range where each key allows
    // overwrites.
    int64_t rand_key = rand_keys[0];
    int rand_column_family = rand_column_families[0];
    auto shared = thread->shared;
    int64_t max_key = shared->GetMaxKey();
    if (rand_key > max_key - FLAGS_range_deletion_width) {
      rand_key =
          thread->rand.Next() % (max_key - FLAGS_range_deletion_width + 1);
    }
    GetDeleteRangeKeyLocks(thread, rand_column_family, rand_key, &range_locks);

    // To track the final write status
    Status s;
    // To track the initial write status
    Status initial_write_s;
    // To track whether WAL write may have succeeded during the initial failed
    // write
    bool initial_wal_write_may_succeed = true;

    std::vector<PendingExpectedValue> pending_expected_values =
        shared->PrepareDeleteRange(rand_column_family, rand_key,
                                   rand_key + FLAGS_range_deletion_width);

    const int covered = static_cast<int>(pending_expected_values.size());
    std::string keystr = Key(rand_key);
    Slice key = keystr;
    auto cfh = column_families_[rand_column_family];
    std::string end_keystr = Key(rand_key + FLAGS_range_deletion_width);
    Slice end_key = end_keystr;
    std::string write_ts_str;
    Slice write_ts;
    uint64_t wait_for_recover_start_time = 0;

    do {
      // In order to commit the expected state for the initial write failed with
      // injected retryable error and successful WAL write, retry the write
      // until it succeeds after the recovery finishes
      if (!s.ok() && IsErrorInjectedAndRetryable(s) &&
          initial_wal_write_may_succeed) {
        std::this_thread::sleep_for(std::chrono::microseconds(1 * 1000 * 1000));
      }
      if (FLAGS_user_timestamp_size) {
        write_ts_str = GetNowNanos();
        write_ts = write_ts_str;
        s = db_->DeleteRange(write_opts, cfh, key, end_key, write_ts);
      } else {
        s = db_->DeleteRange(write_opts, cfh, key, end_key);
      }
      UpdateIfInitialWriteFails(raw_env, s, &initial_write_s,
                                &initial_wal_write_may_succeed,
                                &wait_for_recover_start_time);
    } while (!s.ok() && IsErrorInjectedAndRetryable(s) &&
             initial_wal_write_may_succeed);

    if (!s.ok()) {
      for (PendingExpectedValue& pending_expected_value :
           pending_expected_values) {
        pending_expected_value.Rollback();
      }
      if (IsErrorInjectedAndRetryable(s)) {
        assert(!initial_wal_write_may_succeed);
        return s;
      }
    } else {
      PrintWriteRecoveryWaitTimeIfNeeded(
          raw_env, initial_write_s, initial_wal_write_may_succeed,
          wait_for_recover_start_time, "TestDeleteRange");
      for (PendingExpectedValue& pending_expected_value :
           pending_expected_values) {
        pending_expected_value.Commit();
      }
      thread->stats.AddRangeDeletions(1);
      thread->stats.AddCoveredByRangeDeletions(covered);
    }
    // Single write verification point (no_batched owns it): on success a
    // read-back after Commit; on failure the op status before the fail-fast.
    // No-op unless CPU-corruption verification is on.
    MaybeVerifyCpuCorruption(thread, "deleterange", s);
    if (!s.ok()) {
      if (FLAGS_inject_error_severity == 2) {
        if (!is_db_stopped_ && s.severity() >= Status::Severity::kFatalError) {
          is_db_stopped_ = true;
        } else if (!is_db_stopped_ ||
                   s.severity() < Status::Severity::kFatalError) {
          fprintf(stderr, "delete range error: %s\n", s.ToString().c_str());
          thread->shared->SafeTerminate();
        }
      } else {
        fprintf(stderr, "delete range error: %s\n", s.ToString().c_str());
        thread->shared->SafeTerminate();
      }
    }
    return s;
  }

  // Result of VerifyWholeCfReads(). kSkipped: a read returned a remote IO
  // error that the run tolerates (see IsTolerableNonInjectedRemoteIOError()),
  // so the rest of the check was skipped, as the other db_stress readers do.
  enum class WholeCfCheck { kOk, kSkipped, kFailed };

  // One sample key of a whole-CF replacement check: its position in the
  // group, and its expected state before and after the replacement.
  struct WholeCfSample {
    size_t cf_pos = 0;
    int64_t key = 0;
    bool old_exists = false;
    uint32_t old_value_base = 0;
    bool new_exists = false;
    uint32_t new_value_base = 0;
  };

  // Whole column family replacement that keeps the old data for older
  // snapshots, once every --ingest_external_file_whole_cf_one_in ingestion
  // operations.
  //
  // Background: IngestExternalFiles() with atomic_replace_range = {nullptr,
  // nullptr} and snapshot_consistency = true in every arg replaces all SST
  // files of each column family in the request as one atomic group. A
  // snapshot taken before the call keeps reading the old data of every column
  // family of the group. Newer snapshots and reads without a snapshot read
  // the new data.
  //
  // Steps:
  // 1. Pick one column family, or, half of the time when the DB has more than
  //    one, a group of 2 to 4 column families. Lock every key of each, in
  //    ascending column family order. MaybeClearOneColumnFamily() locks all
  //    keys of one column family in ascending key order, and other operations
  //    lock keys of one column family in ascending order, so these locks
  //    cannot deadlock.
  // 2. Take the snapshot `pre_snapshot` and pick some sample keys. No other
  //    thread can write these keys now, so step 3 records their exact
  //    expected state before and after the replacement.
  // 3. Write the new data of each column family. Keys in a random window of
  //    up to kWholeCfWindow keys get new values, but one in four of them is
  //    left out, so the window also has keys that the replacement deletes.
  //    Existing keys that do not allow overwrite keep their values. All other
  //    keys are left out, so the replacement deletes them. The expected state
  //    of every changed key is updated as pending.
  // 4. Ingest, sometimes through PrepareFileIngestion() and
  //    CommitFileIngestionHandles(). A whole-CF replacement fails with a
  //    retryable error while a compaction of the column family runs, so the
  //    call is retried, on both paths. A call that does not commit must leave
  //    the old state, so reads without a snapshot are checked against it.
  // 5. Check that `pre_snapshot` reads the old state of every sample key in
  //    every column family of the group, in one MultiGet() over all of them,
  //    in Get(), and in iterators from one NewIterators() call. Check that
  //    reads without a snapshot read the new state. Snapshots from
  //    TestAcquireSnapshot() that live across the replacement are checked
  //    again when MaybeReleaseSnapshots() releases them.
  void TestIngestWholeColumnFamilies(ThreadState* thread) {
    // kWholeCfWindow (100000 keys) bounds the number of keys that get new
    // values. Existing keys that do not allow overwrite keep their values and
    // are written wherever they are. The crash test runs this mode only with
    // max_key at most 100000, so there the window covers the whole key space.
    // Both the expected state update and the key locks still cover every key
    // of the column family, which is why the flag requires max_key <= 1000000.
    constexpr int64_t kWholeCfWindow = 100000;
    // Sample keys per column family: kWholeCfRandomSamples keys anywhere and
    // kWholeCfWindowSamples keys in the window, where most values change. Up
    // to 64 sample keys per column family, each read through MultiGet(), Get()
    // and an iterator, keep a call cheap, while a read of the wrong side fails
    // on the first sample whose value changed.
    constexpr int kWholeCfRandomSamples = 32;
    constexpr int kWholeCfWindowSamples = 32;
    // We estimate that a compaction usually ends within a second, so 20 tries
    // 50 ms apart wait up to about one second before the call is given up.
    constexpr int kWholeCfMaxTries = 20;
    constexpr uint64_t kWholeCfRetryWaitMicros = 50000;

    SharedState* shared = thread->shared;
    const int64_t max_key = shared->GetMaxKey();
    if (max_key < 1) {
      return;
    }

    // Step 1: pick and lock the column families.
    const int num_cfs = FLAGS_column_families;
    size_t group_size = 1;
    if (num_cfs > 1 && thread->rand.OneIn(2)) {
      group_size = 2 + thread->rand.Uniform(std::min(num_cfs, 4) - 1);
    }
    std::vector<int> cfs(num_cfs);
    for (int i = 0; i < num_cfs; ++i) {
      cfs[i] = i;
    }
    for (size_t i = 0; i < group_size; ++i) {
      const size_t j = i + thread->rand.Uniform(static_cast<int>(num_cfs - i));
      std::swap(cfs[i], cfs[j]);
    }
    cfs.resize(group_size);
    std::sort(cfs.begin(), cfs.end());
    std::vector<std::vector<std::unique_ptr<MutexLock>>> cf_locks;
    cf_locks.reserve(group_size);
    for (int cf : cfs) {
      cf_locks.push_back(shared->GetLocksForKeyRange(cf, 0, max_key));
    }
    std::vector<ColumnFamilyHandle*> handles;
    handles.reserve(group_size);
    for (int cf : cfs) {
      handles.push_back(column_families_[cf]);
    }

    // Step 2: take the snapshot and pick the sample keys.
    const Snapshot* pre_snapshot = db_->GetSnapshot();
    const int64_t window_width = std::min(max_key, kWholeCfWindow);
    const int64_t window_begin =
        max_key == window_width
            ? 0
            : static_cast<int64_t>(
                  thread->rand.Next() %
                  static_cast<uint64_t>(max_key - window_width + 1));
    const int64_t window_end = window_begin + window_width;
    std::vector<WholeCfSample> samples;
    for (size_t pos = 0; pos < group_size; ++pos) {
      std::set<int64_t> keys;
      for (int i = 0; i < kWholeCfRandomSamples; ++i) {
        keys.insert(static_cast<int64_t>(thread->rand.Next() %
                                         static_cast<uint64_t>(max_key)));
      }
      for (int i = 0; i < kWholeCfWindowSamples; ++i) {
        keys.insert(window_begin +
                    static_cast<int64_t>(thread->rand.Next() %
                                         static_cast<uint64_t>(window_width)));
      }
      for (int64_t key : keys) {
        WholeCfSample sample;
        sample.cf_pos = pos;
        sample.key = key;
        samples.push_back(sample);
      }
    }

    // Step 3: write the new files and update the expected state.
    std::vector<PendingExpectedValue> pending_expected_values;
    std::vector<std::vector<std::string>> files_per_cf(group_size);
    std::vector<std::unique_ptr<SstFileWriter>> writers;
    size_t keys_written = 0;
    size_t keys_deleted = 0;
    bool skip = false;
    Status s;
    size_t next_sample = 0;
    for (size_t pos = 0; s.ok() && !skip && pos < group_size; ++pos) {
      const int cf = cfs[pos];
      const size_t file_count = 1 + thread->rand.Uniform(3);
      // With two or three files, round robin makes the files overlap each
      // other, so they get sequence numbers above the one that the call
      // reserves for the replacement. Otherwise each file holds one part of
      // the key space.
      const bool round_robin = thread->rand.OneIn(2);
      writers.clear();
      writers.resize(file_count);
      size_t entries = 0;
      for (int64_t key = 0; s.ok() && key < max_key; ++key) {
        const ExpectedValue current = shared->Get(cf, key);
        if (current.PendingWrite() || current.PendingDelete()) {
          // Left by a crash of an earlier run; the DB may hold either value.
          skip = true;
          break;
        }
        bool new_exists = current.Exists();
        uint32_t new_value_base = current.GetValueBase();
        bool write = false;
        if (!shared->AllowsOverwrite(key)) {
          write = new_exists;
        } else if (key >= window_begin && key < window_end &&
                   !thread->rand.OneIn(4)) {
          PendingExpectedValue pending = shared->PreparePut(cf, key);
          new_exists = true;
          new_value_base = pending.GetFinalValueBase();
          pending_expected_values.push_back(pending);
          write = true;
        } else {
          if (new_exists) {
            pending_expected_values.push_back(shared->PrepareDelete(cf, key));
            ++keys_deleted;
          }
          new_exists = false;
        }
        while (next_sample < samples.size() &&
               samples[next_sample].cf_pos == pos &&
               samples[next_sample].key == key) {
          WholeCfSample& sample = samples[next_sample];
          sample.old_exists = current.Exists();
          sample.old_value_base = current.GetValueBase();
          sample.new_exists = new_exists;
          sample.new_value_base = new_value_base;
          ++next_sample;
        }
        if (!write) {
          continue;
        }
        const size_t file_idx = round_robin
                                    ? entries % file_count
                                    : static_cast<size_t>(key) * file_count /
                                          static_cast<size_t>(max_key);
        if (writers[file_idx] == nullptr) {
          const std::string filename =
              GetDbPath() + "/." + std::to_string(thread->tid) + "_wholecf_" +
              std::to_string(pos) + "_" + std::to_string(file_idx) + ".sst";
          const Status exists = raw_env->FileExists(filename);
          if (exists.ok()) {
            // Left by a run that stopped before the end of a call, or by a
            // failed delete at the end of a call. If an earlier call with
            // move_files committed and its delete of this name failed, or a
            // crash came first, this name is still a hard link to a live SST
            // of the DB. SstFileWriter::Open() truncates an existing file, so
            // delete the name first. If the delete fails, the call stops, and
            // the run fails unless IsErrorInjectedAndRetryable() accepts the
            // error. raw_env does not inject errors, so only a tolerated remote
            // IO error (--tolerate_non_injected_io_errors_for_remote_dbs) is
            // accepted.
            s = raw_env->DeleteFile(filename);
            if (!s.ok()) {
              break;
            }
          } else if (!exists.IsNotFound()) {
            // The name can exist, so it is not opened. The call stops as for
            // a failed delete.
            s = exists;
            break;
          }
          writers[file_idx].reset(
              new SstFileWriter(EnvOptions(options_), options_));
          s = writers[file_idx]->Open(filename);
          if (!s.ok()) {
            break;
          }
          files_per_cf[pos].push_back(filename);
        }
        char value[100];
        const size_t value_len =
            GenerateValue(new_value_base, value, sizeof(value));
        const Slice v(value, value_len);
        const std::string key_str = Key(key);
        if (FLAGS_use_put_entity_one_in > 0 &&
            (new_value_base % FLAGS_use_put_entity_one_in) == 0) {
          s = writers[file_idx]->PutEntity(
              key_str, GenerateWideColumns(new_value_base, v));
        } else {
          s = writers[file_idx]->Put(key_str, v);
        }
        ++entries;
        ++keys_written;
      }
      if (s.ok() && !skip && entries == 0) {
        // No key of this column family is written (every key would be
        // deleted), so there is no file to ingest.
        skip = true;
      }
      for (size_t i = 0; s.ok() && !skip && i < writers.size(); ++i) {
        if (writers[i] != nullptr) {
          s = writers[i]->Finish();
        }
      }
    }
    writers.clear();
    assert(skip || !s.ok() || next_sample == samples.size());

    if (s.ok() && !skip) {
      // The same check before the replacement. A mismatch here still fails the
      // run, but this call did not cause it: it can come from an earlier
      // replacement or from other code.
      ScopedReadErrorInjectionOff read_errors_off(db_fault_injection_fs_.get());
      if (VerifyWholeCfReads(thread, pre_snapshot, cfs, handles, samples,
                             /*expect_old=*/true,
                             "before replacement") != WholeCfCheck::kOk) {
        skip = true;
      }
    }

    if (s.ok() && skip) {
      thread->stats.AddWholeCfSkipped();
    }

    // Step 4: ingest.
    bool committed = false;
    bool dropped_without_commit = false;
    bool retryable = false;
    int tries = 0;
    std::ostringstream ingest_options_oss;
    if (s.ok() && !skip) {
      IngestExternalFileOptions ingest_options;
      ingest_options.move_files = thread->rand.OneInOpt(2);
      ingest_options.verify_checksums_before_ingest = thread->rand.OneInOpt(2);
      ingest_options.fill_cache = thread->rand.OneInOpt(4);
      ingest_options.file_opening_threads = 1 + thread->rand.Uniform(4);
      ingest_options.snapshot_consistency = true;
      ingest_options.allow_global_seqno = true;
      std::vector<IngestExternalFileArg> args(group_size);
      for (size_t pos = 0; pos < group_size; ++pos) {
        args[pos].column_family = handles[pos];
        args[pos].external_files = files_per_cf[pos];
        args[pos].options = ingest_options;
        args[pos].atomic_replace_range.emplace();
      }
      const bool use_prepare_commit = thread->rand.OneInOpt(
          FLAGS_ingest_external_file_prepare_commit_one_in);
      ingest_options_oss << "num_cfs: " << group_size
                         << ", move_files: " << ingest_options.move_files
                         << ", verify_checksums_before_ingest: "
                         << ingest_options.verify_checksums_before_ingest
                         << ", use_prepare_commit: " << use_prepare_commit;
      // A retry reuses the same files. A failed call deletes only its own
      // links or copies of them; RocksDB deletes the files themselves only
      // after a successful call with move_files.
      for (tries = 1;; ++tries) {
        if (use_prepare_commit) {
          std::unique_ptr<FileIngestionHandle> handle;
          s = db_->PrepareFileIngestion(args, &handle);
          if (s.ok()) {
            if (thread->rand.OneIn(4)) {
              // Cancel instead of committing, through Abort() or the
              // destructor.
              if (thread->rand.OneIn(2)) {
                s = handle->Abort();
              }
              handle.reset();
              dropped_without_commit = true;
            } else {
              std::vector<std::unique_ptr<FileIngestionHandle>> handle_vec;
              handle_vec.push_back(std::move(handle));
              s = db_->CommitFileIngestionHandles(std::move(handle_vec));
            }
          }
        } else {
          s = db_->IngestExternalFiles(args);
        }
        retryable =
            !s.ok() && !dropped_without_commit && IsRetryableWholeCfError(s);
        if (!retryable || tries >= kWholeCfMaxTries) {
          break;
        }
        clock_->SleepForMicroseconds(kWholeCfRetryWaitMicros);
      }
      committed = s.ok() && !dropped_without_commit;
    }

    // Step 5: check the reads. A call that did not commit must leave the old
    // state in every column family of the group.
    WholeCfCheck check = WholeCfCheck::kOk;
    if (committed) {
      ScopedReadErrorInjectionOff read_errors_off(db_fault_injection_fs_.get());
      check = VerifyWholeCfReads(thread, pre_snapshot, cfs, handles, samples,
                                 /*expect_old=*/true, "pre_snapshot");
      // A skipped pre_snapshot check does not skip the latest check.
      if (check != WholeCfCheck::kFailed) {
        const WholeCfCheck latest =
            VerifyWholeCfReads(thread, nullptr, cfs, handles, samples,
                               /*expect_old=*/false, "latest");
        if (latest != WholeCfCheck::kOk) {
          check = latest;
        }
      }
    } else if (tries > 0) {
      ScopedReadErrorInjectionOff read_errors_off(db_fault_injection_fs_.get());
      check = VerifyWholeCfReads(thread, nullptr, cfs, handles, samples,
                                 /*expect_old=*/true, "after failed call");
      // This line shows in the output that the read-back ran, and whether it
      // completed.
      fprintf(
          stdout,
          "[whole-cf] thread %u %s the old state after a call that did not "
          "commit (try %d): %s\n",
          thread->tid,
          check == WholeCfCheck::kOk        ? "checked"
          : check == WholeCfCheck::kSkipped ? "skipped part of the check of"
                                            : "found a mismatch in",
          tries,
          dropped_without_commit ? "aborted or dropped" : s.ToString().c_str());
    }
    if (check == WholeCfCheck::kFailed) {
      fprintf(stderr,
              "whole-CF replacement check failed under options: %s, "
              "window [%" PRIi64 ", %" PRIi64 ")\n",
              ingest_options_oss.str().c_str(), window_begin, window_end);
    }

    if (committed) {
      for (PendingExpectedValue& pending : pending_expected_values) {
        pending.Commit();
      }
      thread->stats.AddWholeCfReplacement(group_size);
      for (int cf : cfs) {
        // Every snapshot at or below this one was taken before the
        // replacement, see `whole_cf_before_seq_`.
        std::atomic<uint64_t>& before_seq = whole_cf_before_seq_[cf];
        uint64_t seen = before_seq.load(std::memory_order_relaxed);
        while (seen < pre_snapshot->GetSequenceNumber() &&
               !before_seq.compare_exchange_weak(
                   seen, pre_snapshot->GetSequenceNumber(),
                   std::memory_order_relaxed)) {
        }
      }
      std::ostringstream cf_list;
      for (size_t pos = 0; pos < group_size; ++pos) {
        cf_list << (pos == 0 ? "" : ",") << cfs[pos];
      }
      // After a failed check the run fails anyway, so print no success line.
      if (check != WholeCfCheck::kFailed) {
        const std::string checked =
            check == WholeCfCheck::kOk
                ? std::to_string(samples.size()) + " samples checked"
                : std::string("check skipped after a remote IO error");
        fprintf(stdout,
                "[whole-cf] thread %u replaced cf {%s} in one call (try %d): "
                "%zu keys written, %zu keys deleted, %s, pre_snapshot seq "
                "%" PRIu64 "\n",
                thread->tid, cf_list.str().c_str(), tries, keys_written,
                keys_deleted, checked.c_str(),
                pre_snapshot->GetSequenceNumber());
      }
    } else {
      for (PendingExpectedValue& pending : pending_expected_values) {
        pending.Rollback();
      }
      if (!s.ok() && retryable) {
        thread->stats.AddWholeCfGaveUp();
        fprintf(stdout, "[whole-cf] thread %u gave up after %d tries: %s\n",
                thread->tid, tries, s.ToString().c_str());
      } else if (!s.ok() && !IsErrorInjectedAndRetryable(s)) {
        fprintf(stderr, "whole-CF replacement error: %s under options: %s\n",
                s.ToString().c_str(), ingest_options_oss.str().c_str());
        thread->shared->SafeTerminate();
      }
    }

    // Delete the external files of this call. Each file can hold a whole
    // column family. RocksDB keeps them after a successful call without
    // move_files, and a failed or skipped call keeps them too.
    for (const std::vector<std::string>& files : files_per_cf) {
      for (const std::string& filename : files) {
        Status delete_status = raw_env->FileExists(filename);
        if (delete_status.ok()) {
          delete_status = raw_env->DeleteFile(filename);
        } else if (delete_status.IsNotFound()) {
          delete_status = Status::OK();
        }
        if (!delete_status.ok()) {
          // Not fatal: the next call of this thread with the same file name
          // checks it again and deletes it first. Printed to stdout, because
          // db_crashtest.py fails a run with any stderr output.
          fprintf(stdout, "[whole-cf] could not delete %s: %s\n",
                  filename.c_str(), delete_status.ToString().c_str());
        }
      }
    }

    db_->ReleaseSnapshot(pre_snapshot);
    // `cf_locks` unlocks the keys when it goes out of scope.
  }

  static bool IsRetryableWholeCfError(const Status& status) {
    // TryAgain: treated as retryable, as in IsRetryableAtomicReplaceError().
    // InvalidArgument: a compaction holds the column family or one of its
    // files. A whole-CF job returns "Atomic replace range (full) overlaps with
    // pending compaction" while a compaction of the column family runs, and
    // "Atomic replace range overlaps with pending compaction" when one of its
    // files is already marked as being compacted. So the match is looser than
    // in IsRetryableAtomicReplaceError().
    return status.IsTryAgain() ||
           (status.IsInvalidArgument() &&
            status.ToString().find("overlaps with pending compaction") !=
                std::string::npos);
  }

  // Reads every sample key at `snapshot` (nullptr: no snapshot) through
  // MultiGet() over all column families of the group, Get(), and iterators
  // from NewIterators(), and compares with the old or new expected state.
  // Returns kFailed after VerificationAbort() on the first mismatch or read
  // error, and kSkipped after a tolerated remote IO error.
  WholeCfCheck VerifyWholeCfReads(
      ThreadState* thread, const Snapshot* snapshot,
      const std::vector<int>& cfs,
      const std::vector<ColumnFamilyHandle*>& handles,
      const std::vector<WholeCfSample>& samples, bool expect_old,
      const char* label) {
    SharedState* shared = thread->shared;
    ReadOptions ropt;
    ropt.snapshot = snapshot;
    ropt.total_order_seek = true;
    const size_t n = samples.size();

    // Compares one read with the expected state. `found` and `value` are the
    // read result; `path` names the read API.
    auto check = [&](const WholeCfSample& sample, bool found,
                     const Slice& value, const char* path) {
      const bool exp_exists =
          expect_old ? sample.old_exists : sample.new_exists;
      const uint32_t exp_base =
          expect_old ? sample.old_value_base : sample.new_value_base;
      // Compares the whole value with the generated value, as
      // VerifyOrSyncValue() does.
      char exp_value[kValueMaxLen];
      const size_t exp_size =
          exp_exists ? GenerateValue(exp_base, exp_value, sizeof(exp_value))
                     : 0;
      if (found == exp_exists &&
          (!found || value == Slice(exp_value, exp_size))) {
        return true;
      }
      std::ostringstream oss;
      oss << "whole-CF " << label << " " << path << " mismatch in cf "
          << cfs[sample.cf_pos] << ": expected "
          << (exp_exists ? "value base " + std::to_string(exp_base)
                         : std::string("not found"))
          << ", got "
          << (!found ? std::string("not found")
              : value.size() < sizeof(uint32_t)
                  ? "a value of " + std::to_string(value.size()) + " bytes"
                  : "value base " + std::to_string(GetValueBase(value)) + " (" +
                        std::to_string(value.size()) + " bytes)")
          << " (old: "
          << (sample.old_exists ? std::to_string(sample.old_value_base)
                                : std::string("not found"))
          << ", new: "
          << (sample.new_exists ? std::to_string(sample.new_value_base)
                                : std::string("not found"))
          << ")";
      VerificationAbort(shared, oss.str(), cfs[sample.cf_pos], sample.key);
      return false;
    };

    // Handles a read error: a tolerated remote IO error skips the rest of the
    // check, and any other error fails it. `sample` is nullptr for an error
    // that belongs to no key.
    auto read_error = [&](const Status& error, const char* path,
                          const WholeCfSample* sample) {
      if (IsTolerableNonInjectedRemoteIOError(error)) {
        fprintf(stdout,
                "[whole-cf] thread %u skipped the %s check after a remote IO "
                "error in %s: %s\n",
                thread->tid, label, path, error.ToString().c_str());
        return WholeCfCheck::kSkipped;
      }
      const std::string msg = std::string("whole-CF ") + label + " " + path +
                              " error: " + error.ToString();
      if (sample == nullptr) {
        VerificationAbort(shared, msg);
      } else {
        VerificationAbort(shared, msg, cfs[sample->cf_pos], sample->key);
      }
      return WholeCfCheck::kFailed;
    };

    // MultiGet over all column families of the group in one call.
    std::vector<std::string> key_strs(n);
    std::vector<Slice> key_slices(n);
    std::vector<ColumnFamilyHandle*> key_cfs(n);
    for (size_t i = 0; i < n; ++i) {
      key_strs[i] = Key(samples[i].key);
      key_slices[i] = key_strs[i];
      key_cfs[i] = handles[samples[i].cf_pos];
    }
    std::vector<PinnableSlice> values(n);
    std::vector<Status> statuses(n);
    db_->MultiGet(ropt, n, key_cfs.data(), key_slices.data(), values.data(),
                  statuses.data());
    for (size_t i = 0; i < n; ++i) {
      if (!statuses[i].ok() && !statuses[i].IsNotFound()) {
        return read_error(statuses[i], "MultiGet", &samples[i]);
      }
      if (!check(samples[i], statuses[i].ok(), values[i], "MultiGet")) {
        return WholeCfCheck::kFailed;
      }
    }

    // Get, one key at a time.
    for (size_t i = 0; i < n; ++i) {
      PinnableSlice value;
      Status s = db_->Get(ropt, key_cfs[i], key_slices[i], &value);
      if (!s.ok() && !s.IsNotFound()) {
        return read_error(s, "Get", &samples[i]);
      }
      if (!check(samples[i], s.ok(), value, "Get")) {
        return WholeCfCheck::kFailed;
      }
    }

    // Iterators over all column families from one NewIterators() call.
    std::vector<Iterator*> raw_iters;
    Status s = db_->NewIterators(ropt, handles, &raw_iters);
    if (!s.ok()) {
      return read_error(s, "NewIterators", nullptr);
    }
    std::vector<std::unique_ptr<Iterator>> iters;
    iters.reserve(raw_iters.size());
    for (Iterator* iter : raw_iters) {
      iters.emplace_back(iter);
    }
    for (size_t i = 0; i < n; ++i) {
      Iterator* iter = iters[samples[i].cf_pos].get();
      iter->Seek(key_slices[i]);
      if (!iter->status().ok()) {
        return read_error(iter->status(), "iterator", &samples[i]);
      }
      const bool found = iter->Valid() && iter->key() == key_slices[i];
      if (!check(samples[i], found, found ? iter->value() : Slice(),
                 "Iterator")) {
        return WholeCfCheck::kFailed;
      }
    }
    return WholeCfCheck::kOk;
  }

  void TestIngestExternalFile(ThreadState* thread,
                              const std::vector<int>& rand_column_families,
                              const std::vector<int64_t>& rand_keys) override {
    if (thread->rand.OneInOpt(FLAGS_ingest_external_file_whole_cf_one_in)) {
      TestIngestWholeColumnFamilies(thread);
      return;
    }
    // When true, we create two sst files, the first one with regular puts for
    // a continuous range of keys, the second one with a standalone range
    // deletion for all the keys. This is to exercise the standalone range
    // deletion file's compaction input optimization.
    bool test_standalone_range_deletion = thread->rand.OneInOpt(
        FLAGS_test_ingest_standalone_range_deletion_one_in);
    bool test_atomic_replace_range =
        !test_standalone_range_deletion &&
        thread->rand.OneInOpt(FLAGS_ingest_external_file_atomic_replace_one_in);
    // When true, reuse the writer's metadata via IngestExternalFileArg's
    // file_infos so ingestion skips re-opening and scanning the file. Not
    // combined with the standalone range deletion mode (a range-del-only file).
    bool use_file_info =
        !test_standalone_range_deletion &&
        thread->rand.OneInOpt(FLAGS_ingest_external_file_use_file_info_one_in);

    Status s;
    std::ostringstream ingest_options_oss;

    SharedState* shared = thread->shared;
    int column_family = rand_column_families[0];
    int64_t key_base = rand_keys[0];
    int64_t key_limit = std::min(shared->GetMaxKey(),
                                 key_base + FLAGS_ingest_external_file_width);
    if (test_atomic_replace_range) {
      auto range = PickAtomicReplaceRange(
          thread, db_, column_families_[column_family], shared);
      if (range.has_value()) {
        key_base = range->first;
        key_limit = range->second;
      } else {
        test_atomic_replace_range = false;
      }
    }
    std::vector<std::unique_ptr<MutexLock>> range_locks;
    range_locks.reserve(FLAGS_ingest_external_file_width);
    std::vector<int64_t> keys;
    keys.reserve(FLAGS_ingest_external_file_width);
    std::vector<uint32_t> values;
    values.reserve(FLAGS_ingest_external_file_width);
    std::vector<PendingExpectedValue> pending_expected_values;
    pending_expected_values.reserve(FLAGS_ingest_external_file_width);

    // Grab locks, add keys
    assert(FLAGS_nooverwritepercent < 100);
    for (int64_t key = key_base; key < key_limit; ++key) {
      if (key == key_base ||
          (key & ((1 << FLAGS_log2_keys_per_lock) - 1)) == 0) {
        range_locks.emplace_back(
            new MutexLock(shared->GetMutexForKey(column_family, key)));
      }
      if (test_standalone_range_deletion || test_atomic_replace_range) {
        // Both range modes need a continuous range of overwriteable keys.
        if (shared->AllowsOverwrite(key)) {
          if (keys.empty() || (!keys.empty() && keys.back() == key - 1)) {
            keys.push_back(key);
          } else {
            keys.clear();
            keys.push_back(key);
          }
        } else {
          if (keys.size() > 0) {
            break;
          } else {
            continue;
          }
        }
      } else {
        if (!shared->AllowsOverwrite(key)) {
          // We could alternatively include `key` that is deleted.
          continue;
        }
        keys.push_back(key);
      }
    }

    if (keys.empty()) {
      return;
    }
    size_t total_keys = keys.size();
    if (test_atomic_replace_range && total_keys < 2) {
      return;
    }

    const size_t data_key_count =
        test_atomic_replace_range ? (total_keys + 1) / 2 : total_keys;
    const size_t data_file_count =
        std::min<size_t>(1 + thread->rand.Uniform(3), data_key_count);
    std::vector<std::string> external_files;
    std::vector<std::string> data_filenames;
    data_filenames.reserve(data_file_count);
    for (size_t file_idx = 0; file_idx < data_file_count; ++file_idx) {
      data_filenames.push_back(GetDbPath() + "/." +
                               std::to_string(thread->tid) + "_" +
                               std::to_string(file_idx) + ".sst");
      external_files.push_back(data_filenames.back());
    }
    std::string standalone_rangedel_filename;
    if (test_standalone_range_deletion) {
      standalone_rangedel_filename = GetDbPath() + "/." +
                                     std::to_string(thread->tid) +
                                     "_standalone_rangedel.sst";
      external_files.push_back(standalone_rangedel_filename);
    }

    // Temporarily disable error injection for preparation
    if (db_fault_injection_fs_) {
      db_fault_injection_fs_->DisableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataRead);
      db_fault_injection_fs_->DisableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataWrite);
    }

    for (const auto& filename : external_files) {
      if (raw_env->FileExists(filename).ok()) {
        // Maybe we terminated abnormally before, so cleanup to give this file
        // ingestion a clean slate
        s = raw_env->DeleteFile(filename);
      }
      if (!s.ok()) {
        return;
      }
    }

    if (db_fault_injection_fs_) {
      db_fault_injection_fs_->EnableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataRead);
      db_fault_injection_fs_->EnableThreadLocalErrorInjection(
          FaultInjectionIOType::kMetadataWrite);
    }

    std::vector<ExternalSstFileInfo> file_infos(data_file_count);
    const auto* block_based_table_options =
        options_.table_factory->GetOptions<BlockBasedTableOptions>();
    // Embedded blobs are supported only by a block-based table whose active
    // format version is at least 7.
    const bool use_embedded_blobs =
        FLAGS_ingest_external_file_with_embedded_blobs &&
        block_based_table_options != nullptr &&
        block_based_table_options->format_version >= 7;
    // This threshold is the largest value size of the default value format.
    // Structured values have other sizes, so any of them at least this large
    // is written as a same-file blob record.
    SstFileWriterEmbeddedBlobOptions embedded_blob_options;
    embedded_blob_options.min_blob_size =
        static_cast<uint64_t>(kRandomValueMaxFactor) * FLAGS_value_size_mult;
    std::deque<SstFileWriter> sst_file_writers;
    for (size_t file_idx = 0; s.ok() && file_idx < data_file_count;
         ++file_idx) {
      sst_file_writers.emplace_back(EnvOptions(options_), options_);
      if (use_embedded_blobs) {
        s = sst_file_writers.back().OpenWithEmbeddedBlobs(
            data_filenames[file_idx], embedded_blob_options);
      } else {
        s = sst_file_writers.back().Open(data_filenames[file_idx]);
      }
    }
    SstFileWriter standalone_rangedel_sst_file_writer(EnvOptions(options_),
                                                      options_);
    if (s.ok() && test_standalone_range_deletion) {
      s = standalone_rangedel_sst_file_writer.Open(
          standalone_rangedel_filename);
    }
    if (!s.ok()) {
      return;
    }

    // Set pending state on expected values and create the files. Atomic range
    // replacement writes alternating keys and clears the holes between them.
    size_t data_key_index = 0;
    for (size_t i = 0; s.ok() && i < total_keys; i++) {
      int64_t key = keys.at(i);
      if (test_atomic_replace_range && i % 2 == 1) {
        pending_expected_values.push_back(
            shared->PrepareDelete(column_family, key));
        continue;
      }

      auto& sst_file_writer =
          sst_file_writers[data_key_index % sst_file_writers.size()];
      ++data_key_index;
      char value[100];
      auto key_str = Key(key);
      const Slice k(key_str);
      Slice v;
      if (test_standalone_range_deletion) {
        assert(i == 0 || keys.at(i - 1) == key - 1);
        s = sst_file_writer.Put(k, v);
      } else {
        PendingExpectedValue pending_expected_value =
            shared->PreparePut(column_family, key);
        const uint32_t value_base = pending_expected_value.GetFinalValueBase();
        const size_t value_len =
            GenerateValue(value_base, value, sizeof(value));
        v = Slice(value, value_len);
        values.push_back(value_base);
        pending_expected_values.push_back(pending_expected_value);
        if (FLAGS_use_put_entity_one_in > 0 &&
            (value_base % FLAGS_use_put_entity_one_in) == 0) {
          WideColumns columns = GenerateWideColumns(values.back(), v);
          s = sst_file_writer.PutEntity(k, columns);
        } else {
          s = sst_file_writer.Put(k, v);
        }
      }
    }
    if (s.ok() && !keys.empty()) {
      for (size_t i = 0; s.ok() && i < sst_file_writers.size(); i++) {
        s = sst_file_writers[i].Finish(&file_infos[i]);
      }
    }

    if (s.ok() && total_keys != 0 && test_standalone_range_deletion) {
      int64_t start_key = keys.at(0);
      int64_t end_key = keys.back() + 1;
      pending_expected_values =
          shared->PrepareDeleteRange(column_family, start_key, end_key);
      auto start_key_str = Key(start_key);
      const Slice start_key_slice(start_key_str);
      auto end_key_str = Key(end_key);
      const Slice end_key_slice(end_key_str);
      s = standalone_rangedel_sst_file_writer.DeleteRange(start_key_slice,
                                                          end_key_slice);
      if (s.ok()) {
        s = standalone_rangedel_sst_file_writer.Finish();
      }
    }
    bool dropped_without_commit = false;
    bool retryable_atomic_replace_error = false;
    if (s.ok()) {
      IngestExternalFileOptions ingest_options;
      ingest_options.move_files = thread->rand.OneInOpt(2);
      ingest_options.verify_checksums_before_ingest = thread->rand.OneInOpt(2);
      ingest_options.verify_checksums_readahead_size =
          thread->rand.OneInOpt(2) ? 1024 * 1024 : 0;
      ingest_options.fill_cache = thread->rand.OneInOpt(4);
      ingest_options.file_opening_threads = 1 + thread->rand.Uniform(4);
      ingest_options.prefetch_lmax_index_and_filter_blocks =
          !thread->rand.OneInOpt(4);
      if (test_atomic_replace_range) {
        ingest_options.snapshot_consistency = false;
        ingest_options.allow_global_seqno = true;
      }
      const bool use_prepare_commit = thread->rand.OneInOpt(
          FLAGS_ingest_external_file_prepare_commit_one_in);
      const bool use_separate_prepare_calls =
          use_prepare_commit && !test_atomic_replace_range &&
          external_files.size() > 1 && thread->rand.OneInOpt(2);
      ingest_options_oss
          << "move_files: " << ingest_options.move_files
          << ", verify_checksums_before_ingest: "
          << ingest_options.verify_checksums_before_ingest
          << ", verify_checksums_readahead_size: "
          << ingest_options.verify_checksums_readahead_size
          << ", fill_cache: " << ingest_options.fill_cache
          << ", file_opening_threads: " << ingest_options.file_opening_threads
          << ", prefetch_lmax_index_and_filter_blocks: "
          << ingest_options.prefetch_lmax_index_and_filter_blocks
          << ", ingest_external_file_data_file_count: " << data_file_count
          << ", num_external_files: " << external_files.size()
          << ", test_standalone_range_deletion: "
          << test_standalone_range_deletion
          << ", test_atomic_replace_range: " << test_atomic_replace_range
          << ", use_prepare_commit: " << use_prepare_commit
          << ", use_separate_prepare_calls: " << use_separate_prepare_calls
          << ", use_file_info: " << use_file_info;
      IngestExternalFileArg arg;
      arg.column_family = column_families_[column_family];
      arg.external_files = external_files;
      arg.options = ingest_options;
      std::string atomic_replace_start;
      std::string atomic_replace_limit;
      if (test_atomic_replace_range) {
        atomic_replace_start = Key(keys.front());
        atomic_replace_limit = Key(keys.back() + 1);
        arg.atomic_replace_range = {
            {atomic_replace_start, atomic_replace_limit}};
      }
      if (use_file_info) {
        for (const auto& file_info : file_infos) {
          arg.file_infos.push_back(file_info.prepared_file_info.get());
        }
      }
      bool attempted_atomic_replace = false;
      if (use_prepare_commit) {
        std::vector<std::unique_ptr<FileIngestionHandle>> handles;
        handles.reserve(use_separate_prepare_calls ? external_files.size() : 1);
        if (use_separate_prepare_calls) {
          for (const auto& external_file : external_files) {
            IngestExternalFileArg file_arg;
            file_arg.column_family = column_families_[column_family];
            file_arg.external_files = {external_file};
            file_arg.options = ingest_options;
            std::unique_ptr<FileIngestionHandle> handle;
            s = db_->PrepareFileIngestion({file_arg}, &handle);
            if (!s.ok()) {
              break;
            }
            handles.push_back(std::move(handle));
          }
        } else {
          std::unique_ptr<FileIngestionHandle> handle;
          attempted_atomic_replace = test_atomic_replace_range;
          s = db_->PrepareFileIngestion({arg}, &handle);
          if (s.ok()) {
            handles.push_back(std::move(handle));
          }
        }
        if (s.ok()) {
          // Occasionally cancel instead of committing, covering both rollback
          // paths.
          if (thread->rand.OneInOpt(4)) {
            if (thread->rand.OneInOpt(2)) {
              for (auto& handle : handles) {
                Status abort_status = handle->Abort();
                if (!abort_status.ok() && s.ok()) {
                  s = abort_status;
                }
              }
            } else {
              handles.clear();  // RAII rollback via destructors
            }
            dropped_without_commit = true;
          } else {
            s = db_->CommitFileIngestionHandles(std::move(handles));
          }
        }
      } else {
        attempted_atomic_replace = test_atomic_replace_range;
        s = db_->IngestExternalFiles({arg});
      }
      if (attempted_atomic_replace && !s.ok() &&
          IsRetryableAtomicReplaceError(s)) {
        dropped_without_commit = true;
        retryable_atomic_replace_error = true;
      }
    }
    if (!s.ok() || dropped_without_commit) {
      for (PendingExpectedValue& pending_expected_value :
           pending_expected_values) {
        pending_expected_value.Rollback();
      }

      if (!s.ok() && !retryable_atomic_replace_error &&
          !IsErrorInjectedAndRetryable(s)) {
        fprintf(stderr,
                "file ingestion error: %s under specified "
                "IngestExternalFileOptions: %s (Empty string or "
                "missing field indicates default option or value is used)\n",
                s.ToString().c_str(), ingest_options_oss.str().c_str());
        thread->shared->SafeTerminate();
      }
    } else {
      for (PendingExpectedValue& pending_expected_value :
           pending_expected_values) {
        pending_expected_value.Commit();
      }
    }
  }

  // Dumps diagnostic information on iterator verification failure.
  // Logs expected-state details, iterator config, and replays the
  // scan with fresh iterators (standard vs trie, direct vs coalescing)
  // to aid triage.
  void DumpIteratorVerificationFailure(
      Iterator* iter, ColumnFamilyHandle* cfh, uint64_t curr, std::size_t index,
      int64_t lb, int64_t ub, uint32_t value_base_from_db, bool must_not_exist,
      bool in_expected_value_base_range,
      const ExpectedValue& pre_read_expected_value,
      const ExpectedValue& post_read_expected_value, const ReadOptions& ro,
      int64_t mid, int64_t step,
      const std::vector<int>& rand_column_families) const {
    fprintf(stderr,
            "Iterator verification details: curr=%llu, index=%zu, "
            "range=[%lld, %lld), value_base_from_db=%u, "
            "must_not_exist=%d, in_expected_value_base_range=%d\n",
            static_cast<unsigned long long>(curr), index,
            static_cast<long long>(lb), static_cast<long long>(ub),
            static_cast<unsigned>(value_base_from_db),
            static_cast<int>(must_not_exist),
            static_cast<int>(in_expected_value_base_range));
    fprintf(stderr,
            "Expected state (pre): raw=0x%08x, value_base=%u, "
            "final_value_base=%u, del_counter=%u, final_del_counter=%u, "
            "deleted=%d, pending_write=%d, pending_delete=%d\n",
            static_cast<unsigned>(pre_read_expected_value.Read()),
            static_cast<unsigned>(pre_read_expected_value.GetValueBase()),
            static_cast<unsigned>(pre_read_expected_value.GetFinalValueBase()),
            static_cast<unsigned>(pre_read_expected_value.GetDelCounter()),
            static_cast<unsigned>(pre_read_expected_value.GetFinalDelCounter()),
            static_cast<int>(pre_read_expected_value.IsDeleted()),
            static_cast<int>(pre_read_expected_value.PendingWrite()),
            static_cast<int>(pre_read_expected_value.PendingDelete()));
    fprintf(
        stderr,
        "Expected state (post): raw=0x%08x, value_base=%u, "
        "final_value_base=%u, del_counter=%u, final_del_counter=%u, "
        "deleted=%d, pending_write=%d, pending_delete=%d\n",
        static_cast<unsigned>(post_read_expected_value.Read()),
        static_cast<unsigned>(post_read_expected_value.GetValueBase()),
        static_cast<unsigned>(post_read_expected_value.GetFinalValueBase()),
        static_cast<unsigned>(post_read_expected_value.GetDelCounter()),
        static_cast<unsigned>(post_read_expected_value.GetFinalDelCounter()),
        static_cast<int>(post_read_expected_value.IsDeleted()),
        static_cast<int>(post_read_expected_value.PendingWrite()),
        static_cast<int>(post_read_expected_value.PendingDelete()));
    fprintf(stderr,
            "Iterator config: allow_unprepared_value=%d, "
            "auto_refresh_iterator_with_snapshot=%d, has_snapshot=%d, "
            "use_multi_cf_iterator=%d, use_trie_index=%d, index_mode=%d, "
            "read_index=%d\n",
            static_cast<int>(ro.allow_unprepared_value),
            static_cast<int>(ro.auto_refresh_iterator_with_snapshot),
            static_cast<int>(ro.snapshot != nullptr),
            static_cast<int>(FLAGS_use_multi_cf_iterator),
            static_cast<int>(FLAGS_use_trie_index), FLAGS_index_mode,
            static_cast<int>(ro.read_index));
    fprintf(stderr, "Iterator value: %s\n",
            iter->value().ToString(true).c_str());

    const std::string failure_key = iter->key().ToString();
    const std::string replay_key = Key(mid);

    auto make_debug_iter =
        [&](const ReadOptions& debug_ro,
            bool use_multi_cf_iter) -> std::unique_ptr<Iterator> {
      if (use_multi_cf_iter) {
        std::vector<ColumnFamilyHandle*> cfhs;
        cfhs.reserve(rand_column_families.size());
        for (auto cf_index : rand_column_families) {
          cfhs.emplace_back(column_families_[cf_index]);
        }
        return db_->NewCoalescingIterator(debug_ro, cfhs);
      }
      return std::unique_ptr<Iterator>(db_->NewIterator(debug_ro, cfh));
    };

    auto dump_debug_iter = [&](const char* label, const ReadOptions& debug_ro,
                               bool use_multi_cf_iter, bool replay_from_mid) {
      auto debug_iter = make_debug_iter(debug_ro, use_multi_cf_iter);
      if (replay_from_mid) {
        debug_iter->Seek(replay_key);
        for (int64_t s = 0; s < step && debug_iter->Valid(); ++s) {
          debug_iter->Next();
        }
      } else {
        debug_iter->Seek(failure_key);
      }

      if (debug_iter->Valid() && debug_ro.allow_unprepared_value) {
        if (!debug_iter->PrepareValue()) {
          assert(!debug_iter->Valid());
        }
      }

      std::string sv_number;
      Status prop_s = debug_iter->GetProperty(
          "rocksdb.iterator.super-version-number", &sv_number);
      fprintf(stderr, "%s (%s): valid=%d, status=%s, sv=%s, key=%s, value=%s\n",
              label, replay_from_mid ? "replay_from_mid" : "seek_failure_key",
              static_cast<int>(debug_iter->Valid()),
              debug_iter->status().ToString().c_str(),
              prop_s.ok() ? sv_number.c_str() : prop_s.ToString().c_str(),
              debug_iter->Valid() ? debug_iter->key().ToString(true).c_str()
                                  : "(invalid)",
              (debug_iter->Valid() &&
               (!debug_ro.allow_unprepared_value || debug_iter->status().ok()))
                  ? debug_iter->value().ToString(true).c_str()
                  : "(n/a)");
    };

    ReadOptions standard_ro = ro;
    standard_ro.read_index = ReadOptions::ReadIndex::kBuiltin;
    ReadOptions trie_ro = ro;
    trie_ro.read_index = ReadOptions::ReadIndex::kPreferCustom;
    dump_debug_iter("Debug standard direct", standard_ro,
                    /*use_multi_cf_iter=*/false,
                    /*replay_from_mid=*/false);
    dump_debug_iter("Debug trie direct", trie_ro, /*use_multi_cf_iter=*/false,
                    /*replay_from_mid=*/false);
    dump_debug_iter("Debug standard direct", standard_ro,
                    /*use_multi_cf_iter=*/false,
                    /*replay_from_mid=*/true);
    dump_debug_iter("Debug trie direct", trie_ro, /*use_multi_cf_iter=*/false,
                    /*replay_from_mid=*/true);
    if (FLAGS_use_multi_cf_iterator) {
      dump_debug_iter("Debug standard coalescing", standard_ro,
                      /*use_multi_cf_iter=*/true,
                      /*replay_from_mid=*/false);
      dump_debug_iter("Debug trie coalescing", trie_ro,
                      /*use_multi_cf_iter=*/true,
                      /*replay_from_mid=*/false);
      dump_debug_iter("Debug standard coalescing", standard_ro,
                      /*use_multi_cf_iter=*/true,
                      /*replay_from_mid=*/true);
      dump_debug_iter("Debug trie coalescing", trie_ro,
                      /*use_multi_cf_iter=*/true,
                      /*replay_from_mid=*/true);
    }
  }

  // Given a key K, this creates an iterator which scans the range
  // [K, K + FLAGS_num_iterations) forward and backward.
  // Then does a random sequence of Next/Prev operations.
  Status TestIterateAgainstExpected(
      ThreadState* thread, const ReadOptions& read_opts,
      const std::vector<int>& rand_column_families,
      const std::vector<int64_t>& rand_keys) override {
    assert(thread);
    assert(!rand_column_families.empty());
    assert(!rand_keys.empty());

    auto shared = thread->shared;
    assert(shared);

    int64_t max_key = shared->GetMaxKey();

    const int64_t num_iter = static_cast<int64_t>(FLAGS_num_iterations);

    int64_t lb = rand_keys[0];
    if (lb > max_key - num_iter) {
      lb = thread->rand.Next() % (max_key - num_iter + 1);
    }

    const int64_t ub = lb + num_iter;

    const int rand_column_family = rand_column_families[0];

    // Testing parallel read and write to the same key with user timestamp
    // is not currently supported
    std::vector<std::unique_ptr<MutexLock>> range_locks;
    if (FLAGS_user_timestamp_size > 0) {
      range_locks = shared->GetLocksForKeyRange(rand_column_family, lb, ub);
    }

    ReadOptions ro(read_opts);

    if (FLAGS_prefix_size > 0) {
      ro.total_order_seek = true;
    }

    std::string read_ts_str;
    Slice read_ts;
    if (FLAGS_user_timestamp_size > 0) {
      read_ts_str = GetReadTimestamp();
      read_ts = read_ts_str;
      ro.timestamp = &read_ts;
    }

    std::string max_key_str;
    Slice max_key_slice;
    if (!FLAGS_destroy_db_initially) {
      max_key_str = Key(max_key);
      max_key_slice = max_key_str;
      // to restrict iterator from reading keys written in batched_op_stress
      // that do not have expected state updated and may not be parseable by
      // GetIntVal().
      ro.iterate_upper_bound = &max_key_slice;
    }
    std::string ub_str;
    std::string lb_str;
    std::function<bool(const TableProperties&)> table_filter;
    if (FLAGS_use_sqfc_for_range_queries) {
      ub_str = Key(ub);
      lb_str = Key(lb);
      table_filter = sqfc_factory_->GetTableFilterForRangeQuery(lb_str, ub_str);
      ro.table_filter = &table_filter;
    }

    ColumnFamilyHandle* const cfh = column_families_[rand_column_family];
    assert(cfh);

    const std::size_t expected_values_size = static_cast<std::size_t>(ub - lb);
    std::vector<ExpectedValue> pre_read_expected_values;
    std::vector<ExpectedValue> post_read_expected_values;

    pre_read_expected_values.reserve(expected_values_size);
    for (int64_t i = 0; i < static_cast<int64_t>(expected_values_size); ++i) {
      pre_read_expected_values.push_back(
          shared->Get(rand_column_family, i + lb));
    }

    // Snapshot initialization timing plays a crucial role here.
    // We want the iterator to reflect the state of the DB between
    // reading `pre_read_expected_values` and `post_read_expected_values`.
    std::unique_ptr<ManagedSnapshot> snapshot = nullptr;
    if (ro.auto_refresh_iterator_with_snapshot) {
      snapshot = std::make_unique<ManagedSnapshot>(db_);
      ro.snapshot = snapshot->snapshot();
    }

    std::unique_ptr<Iterator> iter;
    if (FLAGS_use_multi_cf_iterator) {
      std::vector<ColumnFamilyHandle*> cfhs;
      cfhs.reserve(rand_column_families.size());
      for (auto cf_index : rand_column_families) {
        cfhs.emplace_back(column_families_[cf_index]);
      }
      assert(!cfhs.empty());
      iter = db_->NewCoalescingIterator(ro, cfhs);
    } else {
      iter = std::unique_ptr<Iterator>(db_->NewIterator(ro, cfh));
    }

    post_read_expected_values.reserve(expected_values_size);
    for (int64_t i = 0; i < static_cast<int64_t>(expected_values_size); ++i) {
      post_read_expected_values.push_back(
          shared->Get(rand_column_family, i + lb));
    }

    assert(pre_read_expected_values.size() == expected_values_size &&
           pre_read_expected_values.size() == post_read_expected_values.size());

    std::string op_logs;

    auto check_columns = [&]() {
      assert(iter);
      assert(iter->Valid());

      if (!VerifyWideColumns(iter->value(), iter->columns())) {
        shared->SetVerificationFailure();

        fprintf(stderr,
                "Verification failed for key %s: "
                "Value and columns inconsistent: value: %s, columns: %s\n",
                Slice(iter->key()).ToString(/* hex */ true).c_str(),
                iter->value().ToString(/* hex */ true).c_str(),
                WideColumnsToHex(iter->columns()).c_str());
        fprintf(stderr, "Column family: %s, op_logs: %s\n",
                cfh->GetName().c_str(), op_logs.c_str());

        thread->stats.AddErrors(1);

        return false;
      }

      return true;
    };

    auto check_no_key_in_range = [&](int64_t start, int64_t end) {
      assert(start <= end);
      for (auto j = std::max(start, lb); j < std::min(end, ub); ++j) {
        std::size_t index = static_cast<std::size_t>(j - lb);
        assert(index < pre_read_expected_values.size() &&
               index < post_read_expected_values.size());
        const ExpectedValue pre_read_expected_value =
            pre_read_expected_values[index];
        const ExpectedValue post_read_expected_value =
            post_read_expected_values[index];
        if (ExpectedValueHelper::MustHaveExisted(pre_read_expected_value,
                                                 post_read_expected_value)) {
          // Fail fast to preserve the DB state.
          thread->shared->SetVerificationFailure();
          if (iter->Valid()) {
            fprintf(stderr,
                    "Verification failed. Expected state has key %s, iterator "
                    "is at key %s\n",
                    Slice(Key(j)).ToString(true).c_str(),
                    iter->key().ToString(true).c_str());
          } else {
            fprintf(stderr,
                    "Verification failed. Expected state has key %s, iterator "
                    "is invalid\n",
                    Slice(Key(j)).ToString(true).c_str());
          }
          fprintf(stderr, "Column family: %s, op_logs: %s\n",
                  cfh->GetName().c_str(), op_logs.c_str());
          thread->stats.AddErrors(1);
          return false;
        }
      }
      return true;
    };

    // Forward and backward scan to ensure we cover the entire range [lb, ub).
    // The random sequence Next and Prev test below tends to be very short
    // ranged.
    int64_t last_key = lb - 1;

    std::string key_str = Key(lb);
    iter->Seek(key_str);

    op_logs += "S " + Slice(key_str).ToString(true) + " ";

    uint64_t curr = 0;
    while (true) {
      assert(last_key < ub);

      if (iter->Valid() && ro.allow_unprepared_value) {
        op_logs += "*";

        if (!iter->PrepareValue()) {
          assert(!iter->Valid());
          assert(!iter->status().ok());
        }
      }

      if (!iter->Valid()) {
        if (!iter->status().ok()) {
          if (IsErrorInjectedAndRetryable(iter->status())) {
            return iter->status();
          } else {
            thread->shared->SetVerificationFailure();
            fprintf(stderr, "TestIterate against expected state error: %s\n",
                    iter->status().ToString().c_str());
            fprintf(stderr, "Column family: %s, op_logs: %s\n",
                    cfh->GetName().c_str(), op_logs.c_str());
            thread->stats.AddErrors(1);
            return iter->status();
          }
        }
        if (!check_no_key_in_range(last_key + 1, ub)) {
          return Status::OK();
        }
        break;
      }

      if (!check_columns()) {
        return Status::OK();
      }

      // iter is valid, the range (last_key, current key) was skipped
      GetIntVal(iter->key().ToString(), &curr);
      if (static_cast<int64_t>(curr) <= last_key) {
        thread->shared->SetVerificationFailure();
        fprintf(stderr,
                "TestIterateAgainstExpected failed: found unexpectedly small "
                "key\n");
        fprintf(stderr, "Column family: %s, op_logs: %s\n",
                cfh->GetName().c_str(), op_logs.c_str());
        fprintf(stderr, "Last op found key: %s, expected at least: %s\n",
                Slice(Key(curr)).ToString(true).c_str(),
                Slice(Key(last_key + 1)).ToString(true).c_str());
        thread->stats.AddErrors(1);
        return Status::OK();
      }
      if (!check_no_key_in_range(last_key + 1, static_cast<int64_t>(curr))) {
        return Status::OK();
      }

      last_key = static_cast<int64_t>(curr);
      if (last_key >= ub - 1) {
        break;
      }

      iter->Next();

      op_logs += "N";
    }

    // backward scan -- skip when backward iteration is not supported
    if (FLAGS_test_backward_scan) {
      key_str = Key(ub - 1);
      iter->SeekForPrev(key_str);

      op_logs += " SFP " + Slice(key_str).ToString(true) + " ";

      last_key = ub;
      while (true) {
        assert(lb < last_key);

        if (iter->Valid() && ro.allow_unprepared_value) {
          op_logs += "*";

          if (!iter->PrepareValue()) {
            assert(!iter->Valid());
            assert(!iter->status().ok());
          }
        }

        if (!iter->Valid()) {
          if (!iter->status().ok()) {
            if (IsErrorInjectedAndRetryable(iter->status())) {
              return iter->status();
            } else {
              thread->shared->SetVerificationFailure();
              fprintf(stderr, "TestIterate against expected state error: %s\n",
                      iter->status().ToString().c_str());
              fprintf(stderr, "Column family: %s, op_logs: %s\n",
                      cfh->GetName().c_str(), op_logs.c_str());
              thread->stats.AddErrors(1);
              return iter->status();
            }
          }
          if (!check_no_key_in_range(lb, last_key)) {
            return Status::OK();
          }
          break;
        }

        if (!check_columns()) {
          return Status::OK();
        }

        // the range (current key, last key) was skipped
        GetIntVal(iter->key().ToString(), &curr);
        if (last_key <= static_cast<int64_t>(curr)) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "TestIterateAgainstExpected failed: found unexpectedly large "
                  "key\n");
          fprintf(stderr, "Column family: %s, op_logs: %s\n",
                  cfh->GetName().c_str(), op_logs.c_str());
          fprintf(stderr, "Last op found key: %s, expected at most: %s\n",
                  Slice(Key(curr)).ToString(true).c_str(),
                  Slice(Key(last_key - 1)).ToString(true).c_str());
          thread->stats.AddErrors(1);
          return Status::OK();
        }
        if (!check_no_key_in_range(static_cast<int64_t>(curr + 1), last_key)) {
          return Status::OK();
        }

        last_key = static_cast<int64_t>(curr);
        if (last_key <= lb) {
          break;
        }

        iter->Prev();

        op_logs += "P";
      }
    }

    // Write-prepared/write-unprepared transactions and multi-CF iterator do not
    // support Refresh() yet.
    if (!(FLAGS_use_txn && FLAGS_txn_write_policy != 0) &&
        !FLAGS_use_multi_cf_iterator && thread->rand.OneIn(2)) {
      pre_read_expected_values.clear();
      post_read_expected_values.clear();
      // Refresh after forward/backward scan to allow higher chance of SV
      // change.
      for (int64_t i = 0; i < static_cast<int64_t>(expected_values_size); ++i) {
        pre_read_expected_values.push_back(
            shared->Get(rand_column_family, i + lb));
      }
      if (ro.auto_refresh_iterator_with_snapshot) {
        snapshot = std::make_unique<ManagedSnapshot>(db_);
        ro.snapshot = snapshot->snapshot();
      }
      Status rs = iter->Refresh(ro.snapshot);
      if (!rs.ok() && IsErrorInjectedAndRetryable(rs)) {
        return rs;
      }
      DB_STRESS_ASSERT_OK(rs);
      op_logs += "Refresh ";
      for (int64_t i = 0; i < static_cast<int64_t>(expected_values_size); ++i) {
        post_read_expected_values.push_back(
            shared->Get(rand_column_family, i + lb));
      }

      assert(pre_read_expected_values.size() == expected_values_size &&
             pre_read_expected_values.size() ==
                 post_read_expected_values.size());
    }

    // start from middle of [lb, ub) otherwise it is easy to iterate out of
    // locked range
    const int64_t mid = lb + num_iter / 2;

    key_str = Key(mid);
    const Slice key(key_str);

    // Skip SeekForPrev and Prev when backward scan is not supported.
    if (!FLAGS_test_backward_scan || thread->rand.OneIn(2)) {
      iter->Seek(key);
      op_logs += " S " + key.ToString(true) + " ";
      if (!iter->Valid() && iter->status().ok()) {
        if (!check_no_key_in_range(mid, ub)) {
          return Status::OK();
        }
      } else if (iter->Valid()) {
        GetIntVal(iter->key().ToString(), &curr);
        if (static_cast<int64_t>(curr) < mid) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "TestIterateAgainstExpected failed: found unexpectedly small "
                  "key\n");
          fprintf(stderr, "Column family: %s, op_logs: %s\n",
                  cfh->GetName().c_str(), op_logs.c_str());
          fprintf(stderr, "Last op found key: %s, expected at least: %s\n",
                  Slice(Key(curr)).ToString(true).c_str(),
                  Slice(Key(mid)).ToString(true).c_str());
          thread->stats.AddErrors(1);
          return Status::OK();
        }
      }
    } else {
      iter->SeekForPrev(key);
      op_logs += " SFP " + key.ToString(true) + " ";
      if (!iter->Valid() && iter->status().ok()) {
        // iterator says nothing <= mid
        if (!check_no_key_in_range(lb, mid + 1)) {
          return Status::OK();
        }
      } else if (iter->Valid()) {
        GetIntVal(iter->key().ToString(), &curr);
        if (mid < static_cast<int64_t>(curr)) {
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "TestIterateAgainstExpected failed: found unexpectedly large "
                  "key\n");
          fprintf(stderr, "Column family: %s, op_logs: %s\n",
                  cfh->GetName().c_str(), op_logs.c_str());
          fprintf(stderr, "Last op found key: %s, expected at most: %s\n",
                  Slice(Key(curr)).ToString(true).c_str(),
                  Slice(Key(mid)).ToString(true).c_str());
          thread->stats.AddErrors(1);
          return Status::OK();
        }
      }
    }

    for (int64_t i = 0; i < num_iter && iter->Valid(); ++i) {
      if (ro.allow_unprepared_value) {
        op_logs += "*";

        if (!iter->PrepareValue()) {
          assert(!iter->Valid());
          assert(!iter->status().ok());
          break;
        }
      }

      if (!check_columns()) {
        return Status::OK();
      }

      GetIntVal(iter->key().ToString(), &curr);
      if (static_cast<int64_t>(curr) < lb) {
        iter->Next();
        op_logs += "N";
      } else if (static_cast<int64_t>(curr) >= ub) {
        // Use Next when backward scan is not supported.
        if (!FLAGS_test_backward_scan) {
          iter->Next();
          op_logs += "N";
        } else {
          iter->Prev();
          op_logs += "P";
        }
      } else {
        const uint32_t value_base_from_db = GetValueBase(iter->value());
        std::size_t index = static_cast<std::size_t>(curr - lb);
        assert(index < pre_read_expected_values.size() &&
               index < post_read_expected_values.size());
        const ExpectedValue pre_read_expected_value =
            pre_read_expected_values[index];
        const ExpectedValue post_read_expected_value =
            post_read_expected_values[index];
        const bool must_not_exist = ExpectedValueHelper::MustHaveNotExisted(
            pre_read_expected_value, post_read_expected_value);
        const bool in_expected_value_base_range =
            ExpectedValueHelper::InExpectedValueBaseRange(
                value_base_from_db, pre_read_expected_value,
                post_read_expected_value);
        if (must_not_exist || !in_expected_value_base_range) {
          // Fail fast to preserve the DB state.
          thread->shared->SetVerificationFailure();
          fprintf(stderr,
                  "Verification failed: iterator has key %s, but expected "
                  "state does not.\n",
                  iter->key().ToString(true).c_str());
          fprintf(stderr, "Column family: %s, op_logs: %s\n",
                  cfh->GetName().c_str(), op_logs.c_str());
          DumpIteratorVerificationFailure(
              iter.get(), cfh, curr, index, lb, ub, value_base_from_db,
              must_not_exist, in_expected_value_base_range,
              pre_read_expected_value, post_read_expected_value, ro, mid, i,
              rand_column_families);
          thread->stats.AddErrors(1);
          break;
        }

        if (!FLAGS_test_backward_scan || thread->rand.OneIn(2)) {
          iter->Next();
          op_logs += "N";
          if (!iter->Valid()) {
            break;
          }
          uint64_t next = 0;
          GetIntVal(iter->key().ToString(), &next);
          if (next <= curr) {
            thread->shared->SetVerificationFailure();
            fprintf(stderr,
                    "TestIterateAgainstExpected failed: found unexpectedly "
                    "small key\n");
            fprintf(stderr, "Column family: %s, op_logs: %s\n",
                    cfh->GetName().c_str(), op_logs.c_str());
            fprintf(stderr, "Last op found key: %s, expected at least: %s\n",
                    Slice(Key(next)).ToString(true).c_str(),
                    Slice(Key(curr + 1)).ToString(true).c_str());
            thread->stats.AddErrors(1);
            return Status::OK();
          }
          if (!check_no_key_in_range(static_cast<int64_t>(curr + 1),
                                     static_cast<int64_t>(next))) {
            return Status::OK();
          }
        } else {
          iter->Prev();
          op_logs += "P";
          if (!iter->Valid()) {
            break;
          }
          uint64_t prev = 0;
          GetIntVal(iter->key().ToString(), &prev);
          if (curr <= prev) {
            thread->shared->SetVerificationFailure();
            fprintf(stderr,
                    "TestIterateAgainstExpected failed: found unexpectedly "
                    "large key\n");
            fprintf(stderr, "Column family: %s, op_logs: %s\n",
                    cfh->GetName().c_str(), op_logs.c_str());
            fprintf(stderr, "Last op found key: %s, expected at most: %s\n",
                    Slice(Key(prev)).ToString(true).c_str(),
                    Slice(Key(curr - 1)).ToString(true).c_str());
            thread->stats.AddErrors(1);
            return Status::OK();
          }
          if (!check_no_key_in_range(static_cast<int64_t>(prev + 1),
                                     static_cast<int64_t>(curr))) {
            return Status::OK();
          }
        }
      }
    }

    if (!iter->status().ok()) {
      if (IsErrorInjectedAndRetryable(iter->status())) {
        return iter->status();
      } else {
        thread->shared->SetVerificationFailure();
        fprintf(stderr, "TestIterate against expected state error: %s\n",
                iter->status().ToString().c_str());
        fprintf(stderr, "Column family: %s, op_logs: %s\n",
                cfh->GetName().c_str(), op_logs.c_str());
        thread->stats.AddErrors(1);
        return iter->status();
      }
    }

    thread->stats.AddIterations(1);

    return Status::OK();
  }

  bool VerifyOrSyncValue(int cf, int64_t key, const ReadOptions& opts,
                         SharedState* shared, const std::string& value_from_db,
                         const std::string& msg_prefix, const Status& s) const {
    if (shared->HasVerificationFailedYet()) {
      return false;
    }
    const ExpectedValue expected_value = shared->Get(cf, key);

    if (expected_value.PendingWrite() || expected_value.PendingDelete()) {
      if (s.ok()) {
        // Value exists in db, update state to reflect that
        Slice slice(value_from_db);
        uint32_t value_base = GetValueBase(slice);
        shared->SyncPut(cf, key, value_base);
        return true;
      } else if (s.IsNotFound()) {
        // Value doesn't exist in db, update state to reflect that
        shared->SyncDelete(cf, key);
        return true;
      } else {
        assert(false);
      }
    }
    char expected_value_data[kValueMaxLen];
    size_t expected_value_data_size =
        GenerateValue(expected_value.GetValueBase(), expected_value_data,
                      sizeof(expected_value_data));

    std::ostringstream read_u64ts;
    if (opts.timestamp) {
      read_u64ts << " while read with timestamp: ";
      uint64_t read_ts;
      if (DecodeU64Ts(*opts.timestamp, &read_ts).ok()) {
        read_u64ts << std::to_string(read_ts) << ", ";
      } else {
        read_u64ts << s.ToString()
                   << " Encoded read timestamp: " << opts.timestamp->ToString()
                   << ", ";
      }
    }

    // compare value_from_db with the value in the shared state
    if (s.ok()) {
      const Slice slice(value_from_db);
      const uint32_t value_base_from_db = GetValueBase(slice);
      if (ExpectedValueHelper::MustHaveNotExisted(expected_value,
                                                  expected_value)) {
        VerificationAbort(
            shared, msg_prefix + ": Unexpected value found" + read_u64ts.str(),
            cf, key, value_from_db, "");
        return false;
      }
      if (!ExpectedValueHelper::InExpectedValueBaseRange(
              value_base_from_db, expected_value, expected_value)) {
        VerificationAbort(
            shared, msg_prefix + ": Unexpected value found" + read_u64ts.str(),
            cf, key, value_from_db,
            Slice(expected_value_data, expected_value_data_size));
        return false;
      }
      // TODO: are the length/memcmp() checks repetitive?
      if (value_from_db.length() != expected_value_data_size) {
        VerificationAbort(shared,
                          msg_prefix + ": Length of value read is not equal" +
                              read_u64ts.str(),
                          cf, key, value_from_db,
                          Slice(expected_value_data, expected_value_data_size));
        return false;
      }
      if (memcmp(value_from_db.data(), expected_value_data,
                 expected_value_data_size) != 0) {
        VerificationAbort(shared,
                          msg_prefix + ": Contents of value read don't match" +
                              read_u64ts.str(),
                          cf, key, value_from_db,
                          Slice(expected_value_data, expected_value_data_size));
        return false;
      }
    } else if (s.IsNotFound()) {
      if (ExpectedValueHelper::MustHaveExisted(expected_value,
                                               expected_value)) {
        VerificationAbort(
            shared,
            msg_prefix + ": Value not found " + read_u64ts.str() + s.ToString(),
            cf, key, "", Slice(expected_value_data, expected_value_data_size));
        return false;
      }
    } else {
      VerificationAbort(
          shared,
          msg_prefix + "Non-OK status " + read_u64ts.str() + s.ToString(), cf,
          key, "", Slice(expected_value_data, expected_value_data_size));
      return false;
    }
    return true;
  }

  // Compared to VerifyOrSyncValue, VerifyValueRange takes in a
  // pre_read_expected_value to determine the lower bound of acceptable values.
  // Anything from the pre_read_expected_value to the post_read_expected_value
  // is considered acceptable. VerifyValueRange does not perform the initial
  // "sync" step and does not compare the exact data/lengths for the values.
  // This verification is suitable for verifying secondary or follower databases
  bool VerifyValueRange(int cf, int64_t key, const ReadOptions& opts,
                        SharedState* shared, const std::string& value_from_db,
                        const std::string& msg_prefix, const Status& s,
                        const ExpectedValue& pre_read_expected_value) const {
    if (shared->HasVerificationFailedYet()) {
      return false;
    }
    const ExpectedValue post_read_expected_value = shared->Get(cf, key);
    char expected_value_data[kValueMaxLen];
    size_t expected_value_data_size =
        GenerateValue(post_read_expected_value.GetValueBase(),
                      expected_value_data, sizeof(expected_value_data));

    std::ostringstream read_u64ts;
    if (opts.timestamp) {
      read_u64ts << " while read with timestamp: ";
      uint64_t read_ts;
      if (DecodeU64Ts(*opts.timestamp, &read_ts).ok()) {
        read_u64ts << std::to_string(read_ts) << ", ";
      } else {
        read_u64ts << s.ToString()
                   << " Encoded read timestamp: " << opts.timestamp->ToString()
                   << ", ";
      }
    }

    // Compare value_from_db with the range of possible values from
    // pre_read_expected_value to post_read_expected_value
    if (s.ok()) {
      const Slice slice(value_from_db);
      const uint32_t value_base_from_db = GetValueBase(slice);
      if (ExpectedValueHelper::MustHaveNotExisted(pre_read_expected_value,
                                                  post_read_expected_value)) {
        VerificationAbort(shared,
                          msg_prefix +
                              ": Unexpected value found that should not exist" +
                              read_u64ts.str(),
                          cf, key, value_from_db, "");
        return false;
      }
      if (!ExpectedValueHelper::InExpectedValueBaseRange(
              value_base_from_db, pre_read_expected_value,
              post_read_expected_value)) {
        VerificationAbort(
            shared,
            msg_prefix +
                ": Unexpected value found outside of the value base range" +
                read_u64ts.str(),
            cf, key, value_from_db,
            Slice(expected_value_data, expected_value_data_size));
        return false;
      }
    } else if (s.IsNotFound()) {
      if (ExpectedValueHelper::MustHaveExisted(pre_read_expected_value,
                                               post_read_expected_value)) {
        VerificationAbort(shared,
                          msg_prefix + ": Value not found which should exist" +
                              read_u64ts.str() + s.ToString(),
                          cf, key, "",
                          Slice(expected_value_data, expected_value_data_size));
        return false;
      }
    } else {
      VerificationAbort(
          shared,
          msg_prefix + ": Non-OK status" + read_u64ts.str() + s.ToString(), cf,
          key, "", Slice(expected_value_data, expected_value_data_size));
      return false;
    }
    return true;
  }

  void PrepareTxnDbOptions(SharedState* shared,
                           TransactionDBOptions& txn_db_opts) override {
    txn_db_opts.rollback_deletion_type_callback =
        [shared](TransactionDB*, ColumnFamilyHandle*, const Slice& key) {
          assert(shared);
          uint64_t key_num = 0;
          bool ok = GetIntVal(key.ToString(), &key_num);
          assert(ok);
          (void)ok;
          return !shared->AllowsOverwrite(key_num);
        };
  }

  void MaybeAddKeyToTxnForRYW(
      ThreadState* thread, int column_family, int64_t key, Transaction* txn,
      std::unordered_map<std::string, ExpectedValue>& ryw_expected_values) {
    assert(thread);
    assert(txn);

    SharedState* const shared = thread->shared;
    assert(shared);

    const ExpectedValue expected_value =
        thread->shared->Get(column_family, key);
    bool may_exist = !ExpectedValueHelper::MustHaveNotExisted(expected_value,
                                                              expected_value);
    if (!shared->AllowsOverwrite(key) &&
        (may_exist || FLAGS_txn_write_batch_flush_threshold > 0)) {
      // Just do read your write checks for keys that allow overwrites. With a
      // nonzero --txn_write_batch_flush_threshold, the writes of this check
      // reach the DB (see ScopedReadYourOwnWriteTxnWrite), so skip every key
      // that does not allow overwrites. The check could otherwise write a
      // Delete for a key that must only be deleted with SingleDelete. It also
      // avoids a race: "may_exist" is read before the transaction locks the
      // key, so a concurrent first Put could make this write a second Put.
      return;
    }

    // With a 1 in 10 probability, insert the just added key in the batch
    // into the transaction. This will create an overlap with the MultiGet
    // keys and exercise some corner cases in the code
    if (thread->rand.OneIn(10)) {
      assert(column_family >= 0);
      assert(column_family < static_cast<int>(column_families_.size()));

      ColumnFamilyHandle* const cfh = column_families_[column_family];
      assert(cfh);

      const std::string k = Key(key);

      enum class Op {
        PutOrPutEntity,
        Merge,
        Delete,
        // add new operations above this line
        NumberOfOps
      };

      const Op op = static_cast<Op>(
          thread->rand.Uniform(static_cast<int>(Op::NumberOfOps)));

      Status s;

      ExpectedValue new_expected_value;

      // The write can write the batch of the transaction to the DB. See
      // ScopedReadYourOwnWriteTxnWrite.
      ScopedReadYourOwnWriteTxnWrite scoped_write(db_fault_injection_fs_.get());
      switch (op) {
        case Op::PutOrPutEntity:
        case Op::Merge: {
          ExpectedValue put_value;
          put_value.SyncPut(static_cast<uint32_t>(thread->rand.Uniform(
              static_cast<int>(ExpectedValue::GetValueBaseMask()))));
          new_expected_value = put_value;

          const uint32_t value_base = put_value.GetValueBase();

          char value[100];
          const size_t sz = GenerateValue(value_base, value, sizeof(value));
          const Slice v(value, sz);

          // With a nonzero --txn_write_batch_flush_threshold, a Merge of this
          // check can reach the DB before the transaction is rolled back. With
          // --txn_rollback_merge_operands=false, the rollback does not undo
          // merge operands that are in the DB, which is the documented behavior
          // of TransactionDBOptions::rollback_merge_operands. The merge operand
          // would then stay visible and break the expected values, so this case
          // writes a Put instead.
          const bool merge_may_stay_after_rollback =
              FLAGS_txn_write_batch_flush_threshold > 0 &&
              !FLAGS_txn_rollback_merge_operands;
          if (op == Op::PutOrPutEntity || !FLAGS_use_merge ||
              merge_may_stay_after_rollback) {
            if (FLAGS_use_put_entity_one_in > 0 &&
                (value_base % FLAGS_use_put_entity_one_in) == 0) {
              s = txn->PutEntity(cfh, k, GenerateWideColumns(value_base, v));
            } else {
              s = txn->Put(cfh, k, v);
            }
          } else {
            s = txn->Merge(cfh, k, v);
          }

          break;
        }
        case Op::Delete: {
          ExpectedValue delete_value;
          delete_value.SyncDelete();
          new_expected_value = delete_value;

          s = txn->Delete(cfh, k);
          break;
        }
        case Op::NumberOfOps:
        default:
          assert(false);
      }

      if (IsExpectedTxnError(s)) {
        return;
      }

      ryw_expected_values[k] = new_expected_value;

      if (!s.ok()) {
        fprintf(stderr,
                "Transaction write error in read-your-own-write test: %s\n",
                s.ToString().c_str());
        shared->SafeTerminate();
      }
    }
  }
};

StressTest* CreateNonBatchedOpsStressTest(int db_index,
                                          const std::string& db_path,
                                          const std::string& ev_path,
                                          const std::string& sec_path) {
  return new NonBatchedOpsStressTest(db_index, db_path, ev_path, sec_path);
}

}  // namespace ROCKSDB_NAMESPACE
#endif  // GFLAGS
