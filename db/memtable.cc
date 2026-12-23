//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/memtable.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <type_traits>

#include "db/blob/blob_fetcher.h"
#include "db/blob/blob_file_partition_manager.h"
#include "db/dbformat.h"
#include "db/kv_checksum.h"
#include "db/merge_context.h"
#include "db/merge_helper.h"
#include "db/pinned_iterators_manager.h"
#include "db/range_tombstone_fragmenter.h"
#include "db/read_callback.h"
#include "db/wide/wide_column_serialization.h"
#include "logging/logging.h"
#include "memory/arena.h"
#include "memory/memory_usage.h"
#include "monitoring/perf_context_imp.h"
#include "monitoring/perf_step_timer.h"
#include "monitoring/statistics_impl.h"
#include "options/options_helper.h"
#include "port/lang.h"
#include "port/port.h"
#include "rocksdb/advanced_iterator.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/merge_operator.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/types.h"
#include "rocksdb/write_buffer_manager.h"
#include "table/internal_iterator.h"
#include "table/iterator_wrapper.h"
#include "test_util/sync_point.h"
#include "util/atomic.h"
#include "util/autovector.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/coding_lean.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {

namespace {

Status PushWideColumnEntityDefaultOperand(const Slice& user_key,
                                          const Slice& entity,
                                          MergeContext* merge_context,
                                          bool operand_pinned,
                                          const BlobFetcher* blob_fetcher) {
  assert(merge_context != nullptr);

  Slice value_of_default;
  bool is_blob_reference = false;
  Status status = WideColumnSerialization::GetValueOfDefaultColumn(
      entity, value_of_default, is_blob_reference);
  if (!status.ok()) {
    return status;
  }
  if (!is_blob_reference) {
    merge_context->PushOperand(value_of_default, operand_pinned);
    return status;
  }

  PinnableSlice resolved_default;
  status = WideColumnSerialization::ResolveDefaultColumnBlobReference(
      value_of_default, user_key, blob_fetcher, resolved_default);
  if (status.ok()) {
    // Resolved value is backed by this stack-local PinnableSlice, so copy it
    // into MergeContext instead of pinning its storage.
    merge_context->PushOperand(Slice(resolved_default), false);
  }
  return status;
}

Status MergeWithWideColumnEntityBaseValue(
    const Slice& user_key, const Slice& entity,
    const MergeOperator* merge_operator, MergeContext* merge_context,
    Logger* logger, Statistics* statistics, SystemClock* clock,
    std::string* value, PinnableWideColumns* columns,
    const BlobFetcher* blob_fetcher) {
  assert(merge_context != nullptr);

  std::string resolved_entity;
  Slice effective_entity;
  Status status = WideColumnSerialization::ResolveEntityForMerge(
      entity, user_key, blob_fetcher, nullptr /* prefetch_buffers */,
      resolved_entity, effective_entity);
  if (!status.ok()) {
    return status;
  }

  // `op_failure_scope` (an output parameter) is not provided (set to nullptr)
  // since a failure must be propagated regardless of its value.
  return MergeHelper::TimedFullMerge(
      merge_operator, user_key, MergeHelper::kWideBaseValue, effective_entity,
      merge_context->GetOperands(), logger, statistics, clock,
      /* update_num_ops_stats */ true, /* op_failure_scope */ nullptr, value,
      columns);
}

}  // namespace

ImmutableMemTableOptions::ImmutableMemTableOptions(
    const ImmutableOptions& ioptions,
    const MutableCFOptions& mutable_cf_options)
    : arena_block_size(mutable_cf_options.arena_block_size),
      memtable_prefix_bloom_bits(
          static_cast<uint32_t>(
              static_cast<double>(mutable_cf_options.write_buffer_size) *
              mutable_cf_options.memtable_prefix_bloom_size_ratio) *
          8u),
      memtable_huge_page_size(mutable_cf_options.memtable_huge_page_size),
      memtable_whole_key_filtering(
          mutable_cf_options.memtable_whole_key_filtering),
      inplace_update_support(ioptions.inplace_update_support),
      inplace_update_num_locks(mutable_cf_options.inplace_update_num_locks),
      inplace_callback(ioptions.inplace_callback),
      max_successive_merges(mutable_cf_options.max_successive_merges),
      strict_max_successive_merges(
          mutable_cf_options.strict_max_successive_merges),
      statistics(ioptions.stats),
      merge_operator(ioptions.merge_operator.get()),
      info_log(ioptions.logger),
      protection_bytes_per_key(
          mutable_cf_options.memtable_protection_bytes_per_key),
      allow_data_in_errors(ioptions.allow_data_in_errors),
      paranoid_memory_checks(mutable_cf_options.paranoid_memory_checks),
      memtable_verify_per_key_checksum_on_seek(
          mutable_cf_options.memtable_verify_per_key_checksum_on_seek),
      memtable_batch_lookup_optimization(
          ioptions.memtable_batch_lookup_optimization) {}

void ReadOnlyMemTable::ProtectSealedBlobFiles(
    const std::shared_ptr<BlobFilePartitionManager>& blob_partition_manager,
    const std::vector<uint64_t>& file_numbers) {
  if (file_numbers.empty()) {
    return;
  }

  assert(blob_partition_manager != nullptr);
  if (protected_blob_file_manager_ == nullptr) {
    protected_blob_file_manager_ = blob_partition_manager;
  } else {
    assert(protected_blob_file_manager_.get() == blob_partition_manager.get());
  }

  std::vector<uint64_t> newly_protected_file_numbers;
  newly_protected_file_numbers.reserve(file_numbers.size());
  for (uint64_t file_number : file_numbers) {
    auto it = std::find(protected_blob_file_numbers_.begin(),
                        protected_blob_file_numbers_.end(), file_number);
    if (it != protected_blob_file_numbers_.end()) {
      continue;
    }
    protected_blob_file_numbers_.push_back(file_number);
    newly_protected_file_numbers.push_back(file_number);
  }

  if (!newly_protected_file_numbers.empty()) {
    protected_blob_file_manager_->ProtectSealedBlobFileNumbers(
        newly_protected_file_numbers);
  }
}

void ReadOnlyMemTable::ReleaseProtectedSealedBlobFiles() {
  if (protected_blob_file_manager_ == nullptr) {
    assert(protected_blob_file_numbers_.empty());
    return;
  }

  std::shared_ptr<BlobFilePartitionManager> blob_partition_manager =
      std::move(protected_blob_file_manager_);
  blob_partition_manager->UnprotectSealedBlobFileNumbers(
      protected_blob_file_numbers_);
  protected_blob_file_numbers_.clear();
}

MemTable::MemTable(const InternalKeyComparator& cmp,
                   const ImmutableOptions& ioptions,
                   const MutableCFOptions& mutable_cf_options,
                   WriteBufferManager* write_buffer_manager,
                   SequenceNumber latest_seq, uint32_t column_family_id,
                   FlushInitiator* flush_initiator)
    : comparator_(cmp),
      moptions_(ioptions, mutable_cf_options),
      kArenaBlockSize(Arena::OptimizeBlockSize(moptions_.arena_block_size)),
      mem_tracker_(write_buffer_manager, flush_initiator),
      arena_(moptions_.arena_block_size,
             (write_buffer_manager != nullptr &&
              (write_buffer_manager->enabled() ||
               write_buffer_manager->cost_to_cache()))
                 ? &mem_tracker_
                 : nullptr,
             mutable_cf_options.memtable_huge_page_size),
      table_(ioptions.memtable_factory->CreateMemTableRepWithOptions(
          comparator_, &arena_, mutable_cf_options.prefix_extractor.get(),
          ioptions.logger, column_family_id,
          MemTableRepOptions{moptions_.paranoid_memory_checks,
                             moptions_.protection_bytes_per_key})),
      // range del table must support concurrent inserts
      range_del_table_(SkipListFactory().CreateMemTableRep(
          comparator_, &arena_, nullptr /* transform */, ioptions.logger,
          column_family_id)),
      is_range_del_table_empty_(true),
      data_size_(0),
      num_entries_(0),
      num_deletes_(0),
      num_range_deletes_(0),
      write_buffer_size_(mutable_cf_options.write_buffer_size),
      first_seqno_(0),
      earliest_seqno_(latest_seq),
      creation_seq_(latest_seq),
      min_prep_log_referenced_(0),
      locks_(moptions_.inplace_update_support
                 ? moptions_.inplace_update_num_locks
                 : 0),
      prefix_extractor_(mutable_cf_options.prefix_extractor.get()),
      flush_state_(FLUSH_NOT_REQUESTED),
      clock_(ioptions.clock),
      insert_with_hint_prefix_extractor_(
          ioptions.memtable_insert_with_hint_prefix_extractor.get()),
      oldest_key_time_(std::numeric_limits<uint64_t>::max()),
      approximate_memory_usage_(0),
      memtable_max_range_deletions_(
          mutable_cf_options.memtable_max_range_deletions),
      range_tombstone_conversion_cache_invalidation_threshold_(
          mutable_cf_options
              .range_tombstone_conversion_cache_invalidation_threshold),
      key_validation_callback_(
          (moptions_.protection_bytes_per_key != 0 &&
           moptions_.memtable_verify_per_key_checksum_on_seek)
              ? std::bind(&MemTable::ValidateKey, this, std::placeholders::_1,
                          std::placeholders::_2)
              : std::function<Status(const char*, bool)>(nullptr)),
      entry_view_validation_callback_(
          (moptions_.protection_bytes_per_key != 0 &&
           moptions_.memtable_verify_per_key_checksum_on_seek)
              ? std::bind(&MemTable::ValidateEntryView, this,
                          std::placeholders::_1, std::placeholders::_2)
              : MemTableRep::EntryViewValidationCallback(nullptr)) {
  // ColumnFamilyData::ValidateMemTableOptions() decides from the factory's
  // UseCustomKeyStorage() which settings to reject, so the factory and its reps
  // must agree.
  use_custom_key_storage_ = table_->UseCustomKeyStorage();
  assert(ioptions.memtable_factory->UseCustomKeyStorage() ==
         use_custom_key_storage_);
  UpdateFlushState();
  // something went wrong if we need to flush before inserting anything
  assert(!ShouldScheduleFlush());

  // use bloom_filter_ for both whole key and prefix bloom filter
  if ((prefix_extractor_ || moptions_.memtable_whole_key_filtering) &&
      moptions_.memtable_prefix_bloom_bits > 0) {
    bloom_filter_.reset(
        new DynamicBloom(&arena_, moptions_.memtable_prefix_bloom_bits,
                         6 /* hard coded 6 probes */,
                         moptions_.memtable_huge_page_size, ioptions.logger));
  }
  // Initialize cached_range_tombstone_ here since it could
  // be read before it is constructed in MemTable::Add(), which could also lead
  // to a data race on the global mutex table backing atomic shared_ptr.
  InvalidateRangeTombstoneCache();
  const Comparator* ucmp = cmp.user_comparator();
  assert(ucmp);
  ts_sz_ = ucmp->timestamp_size();
}

MemTable::~MemTable() {
  mem_tracker_.FreeMem();
  assert(refs_ == 0);
}

size_t MemTable::ApproximateMemoryUsage() {
  autovector<size_t> usages = {
      arena_.ApproximateMemoryUsage(), table_->ApproximateMemoryUsage(),
      range_del_table_->ApproximateMemoryUsage(),
      ROCKSDB_NAMESPACE::ApproximateMemoryUsage(insert_hints_)};
  size_t total_usage = 0;
  for (size_t usage : usages) {
    // If usage + total_usage >= kMaxSizet, return kMaxSizet.
    // the following variation is to avoid numeric overflow.
    if (usage >= std::numeric_limits<size_t>::max() - total_usage) {
      return std::numeric_limits<size_t>::max();
    }
    total_usage += usage;
  }
  approximate_memory_usage_.StoreRelaxed(total_usage);
  // otherwise, return the actual usage
  return total_usage;
}

bool MemTable::ShouldFlushNow() {
  if (IsMarkedForFlush()) {
    // TODO: dedicated flush reason when marked for flush
    return true;
  }

  // This is set if memtable_max_range_deletions is > 0,
  // and that many range deletions are done
  if (memtable_max_range_deletions_ > 0 &&
      num_range_deletes_.LoadRelaxed() >=
          static_cast<uint64_t>(memtable_max_range_deletions_)) {
    return true;
  }

  size_t write_buffer_size = write_buffer_size_.LoadRelaxed();
  // In a lot of times, we cannot allocate arena blocks that exactly matches the
  // buffer size. Thus we have to decide if we should over-allocate or
  // under-allocate.
  // This constant variable can be interpreted as: if we still have more than
  // "kAllowOverAllocationRatio * kArenaBlockSize" space left, we'd try to over
  // allocate one more block.
  const double kAllowOverAllocationRatio = 0.6;

  // range deletion use skip list which allocates all memeory through `arena_`
  assert(range_del_table_->ApproximateMemoryUsage() == 0);
  // If arena still have room for new block allocation, we can safely say it
  // shouldn't flush.
  auto allocated_memory =
      table_->ApproximateMemoryUsage() + arena_.MemoryAllocatedBytes();

  approximate_memory_usage_.StoreRelaxed(allocated_memory);

  // if we can still allocate one more block without exceeding the
  // over-allocation ratio, then we should not flush.
  if (allocated_memory + kArenaBlockSize <
      write_buffer_size + kArenaBlockSize * kAllowOverAllocationRatio) {
    return false;
  }

  // if user keeps adding entries that exceeds write_buffer_size, we need to
  // flush earlier even though we still have much available memory left.
  if (allocated_memory >
      write_buffer_size + kArenaBlockSize * kAllowOverAllocationRatio) {
    return true;
  }

  // In this code path, Arena has already allocated its "last block", which
  // means the total allocatedmemory size is either:
  //  (1) "moderately" over allocated the memory (no more than `0.6 * arena
  // block size`. Or,
  //  (2) the allocated memory is less than write buffer size, but we'll stop
  // here since if we allocate a new arena block, we'll over allocate too much
  // more (half of the arena block size) memory.
  //
  // In either case, to avoid over-allocate, the last block will stop allocation
  // when its usage reaches a certain ratio, which we carefully choose "0.75
  // full" as the stop condition because it addresses the following issue with
  // great simplicity: What if the next inserted entry's size is
  // bigger than AllocatedAndUnused()?
  //
  // The answer is: if the entry size is also bigger than 0.25 *
  // kArenaBlockSize, a dedicated block will be allocated for it; otherwise
  // arena will anyway skip the AllocatedAndUnused() and allocate a new, empty
  // and regular block. In either case, we *overly* over-allocated.
  //
  // Therefore, setting the last block to be at most "0.75 full" avoids both
  // cases.
  //
  // NOTE: the average percentage of waste space of this approach can be counted
  // as: "arena block size * 0.25 / write buffer size". User who specify a small
  // write buffer size and/or big arena block size may suffer.
  return arena_.AllocatedAndUnused() < kArenaBlockSize / 4;
}

FlushReason MemTable::GetFlushReason() const {
  if (memtable_max_range_deletions_ > 0 &&
      num_range_deletes_.LoadRelaxed() >=
          static_cast<uint64_t>(memtable_max_range_deletions_)) {
    return FlushReason::kMemtableMaxRangeDeletions;
  }
  return FlushReason::kWriteBufferFull;
}

void MemTable::UpdateFlushState() {
  auto state = flush_state_.load(std::memory_order_relaxed);
  if (state == FLUSH_NOT_REQUESTED && ShouldFlushNow()) {
    // ignore CAS failure, because that means somebody else requested
    // a flush
    flush_state_.compare_exchange_strong(state, FLUSH_REQUESTED,
                                         std::memory_order_relaxed,
                                         std::memory_order_relaxed);
  }
}

void MemTable::UpdateOldestKeyTime() {
  uint64_t oldest_key_time = oldest_key_time_.load(std::memory_order_relaxed);
  if (oldest_key_time == std::numeric_limits<uint64_t>::max()) {
    int64_t current_time = 0;
    auto s = clock_->GetCurrentTime(&current_time);
    if (s.ok()) {
      assert(current_time >= 0);
      // If fail, the timestamp is already set.
      oldest_key_time_.compare_exchange_strong(
          oldest_key_time, static_cast<uint64_t>(current_time),
          std::memory_order_relaxed, std::memory_order_relaxed);
    }
  }
}

namespace {
Status ChecksumMismatchStatus(const Slice& user_key, ValueType type,
                              SequenceNumber seq, bool allow_data_in_errors) {
  std::string msg(
      "Corrupted memtable entry, per key-value checksum verification "
      "failed.");
  if (allow_data_in_errors) {
    msg.append("Unrecognized value type: " +
               std::to_string(static_cast<int>(type)) + ". ");
    msg.append("User key: " + user_key.ToString(/*hex=*/true) + ". ");
    msg.append("seq: " + std::to_string(seq) + ".");
  }
  return Status::Corruption(msg.c_str());
}

}  // namespace

Status MemTable::VerifyEntryChecksum(const char* entry,
                                     uint32_t protection_bytes_per_key,
                                     bool allow_data_in_errors) {
  if (protection_bytes_per_key == 0) {
    return Status::OK();
  }
  uint32_t key_length;
  const char* key_ptr = GetVarint32Ptr(entry, entry + 5, &key_length);
  if (key_ptr == nullptr) {
    return Status::Corruption("Unable to parse internal key length");
  }
  if (key_length < 8) {
    return Status::Corruption("Memtable entry internal key length too short.");
  }
  Slice user_key = Slice(key_ptr, key_length - 8);

  const uint64_t tag = DecodeFixed64(key_ptr + key_length - 8);
  ValueType type;
  SequenceNumber seq;
  UnPackSequenceAndType(tag, &seq, &type);

  uint32_t value_length = 0;
  const char* value_ptr = GetVarint32Ptr(
      key_ptr + key_length, key_ptr + key_length + 5, &value_length);
  if (value_ptr == nullptr) {
    return Status::Corruption("Unable to parse internal key value");
  }
  Slice value = Slice(value_ptr, value_length);

  const char* checksum_ptr = value_ptr + value_length;
  bool match =
      ProtectionInfo64()
          .ProtectKVO(user_key, value, type)
          .ProtectS(seq)
          .Verify(static_cast<uint8_t>(protection_bytes_per_key), checksum_ptr);
  if (!match) {
    return ChecksumMismatchStatus(user_key, type, seq, allow_data_in_errors);
  }
  return Status::OK();
}

// The same steps as the const char* overload, which encoded-entry iterators
// and ValidateKey() call; it does not call this one, so they stay one call per
// entry.
Status MemTable::VerifyEntryChecksum(const MemTableRep::EntryView& entry,
                                     uint32_t protection_bytes_per_key,
                                     bool allow_data_in_errors) {
  if (protection_bytes_per_key == 0) {
    return Status::OK();
  }
  const Slice& internal_key = entry.internal_key;
  if (internal_key.size() < 8) {
    return Status::Corruption("Memtable entry internal key length too short.");
  }
  Slice user_key(internal_key.data(), internal_key.size() - 8);

  const uint64_t tag = DecodeFixed64(user_key.data() + user_key.size());
  ValueType type;
  SequenceNumber seq;
  UnPackSequenceAndType(tag, &seq, &type);

  uint32_t value_length = 0;
  const char* value_ptr = GetVarint32Ptr(
      entry.encoded_value, entry.encoded_value + 5, &value_length);
  if (value_ptr == nullptr) {
    return Status::Corruption("Unable to parse internal key value");
  }
  Slice value = Slice(value_ptr, value_length);

  const char* checksum_ptr = value_ptr + value_length;
  bool match =
      ProtectionInfo64()
          .ProtectKVO(user_key, value, type)
          .ProtectS(seq)
          .Verify(static_cast<uint8_t>(protection_bytes_per_key), checksum_ptr);
  if (!match) {
    return ChecksumMismatchStatus(user_key, type, seq, allow_data_in_errors);
  }
  return Status::OK();
}

int MemTable::KeyComparator::operator()(const char* prefix_len_key1,
                                        const char* prefix_len_key2) const {
  // Internal keys are encoded as length-prefixed strings.
  Slice k1 = GetLengthPrefixedSlice(prefix_len_key1);
  Slice k2 = GetLengthPrefixedSlice(prefix_len_key2);
  return comparator.CompareKeySeq(k1, k2);
}

int MemTable::KeyComparator::operator()(
    const char* prefix_len_key, const KeyComparator::DecodedType& key) const {
  // Internal keys are encoded as length-prefixed strings.
  Slice a = GetLengthPrefixedSlice(prefix_len_key);
  return comparator.CompareKeySeq(a, key);
}

void MemTableRep::InsertConcurrently(KeyHandle /*handle*/) {
  throw std::runtime_error("concurrent insert not supported");
}

Slice MemTableRep::UserKey(const char* key) const {
  Slice slice = GetLengthPrefixedSlice(key);
  return Slice(slice.data(), slice.size() - 8);
}

KeyHandle MemTableRep::Allocate(const size_t len, char** buf) {
  *buf = allocator_->Allocate(len);
  return static_cast<KeyHandle>(*buf);
}

// Encode a suitable internal key target for "target" and return it.
// Uses *scratch as scratch space, and the returned pointer will point
// into this scratch space.
const char* EncodeKey(std::string* scratch, const Slice& target) {
  scratch->clear();
  PutVarint32(scratch, static_cast<uint32_t>(target.size()));
  scratch->append(target.data(), target.size());
  return scratch->data();
}

// Shared by both MemTableIteratorImpl instantiations, so callers name Kind
// without picking one.
struct MemTableIteratorKind {
  enum Kind { kPointEntries, kRangeDelEntries };
};

// kUseCustomKeyStorage selects how keys and values are read: from encoded
// entries (false), or through MemTableRep::Iterator::entry_view() for a rep
// with custom key storage (true), whose keys may be rebuilt on each move. Each
// instantiation is final, so calls between its own methods (for example key()
// from write_unix_time() and NextAndGetResult()) are direct, and neither has a
// per-call branch on the key storage.
template <bool kUseCustomKeyStorage>
class MemTableIteratorImpl final : public InternalIterator,
                                   public MemTableIteratorKind {
 public:
  MemTableIteratorImpl(
      Kind kind, const MemTable& mem, const ReadOptions& read_options,
      UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping = nullptr,
      Arena* arena = nullptr,
      const SliceTransform* cf_prefix_extractor = nullptr)
      : bloom_(nullptr),
        prefix_extractor_(mem.prefix_extractor_),
        comparator_(mem.comparator_),
        seqno_to_time_mapping_(seqno_to_time_mapping),
        status_(Status::OK()),
        logger_(mem.moptions_.info_log),
        ts_sz_(mem.ts_sz_),
        protection_bytes_per_key_(mem.moptions_.protection_bytes_per_key),
        valid_(false),
        value_pinned_(
            !mem.GetImmutableMemTableOptions()->inplace_update_support),
        arena_mode_(arena != nullptr),
        paranoid_memory_checks_(mem.moptions_.paranoid_memory_checks),
        validate_on_seek_(
            mem.moptions_.paranoid_memory_checks ||
            mem.moptions_.memtable_verify_per_key_checksum_on_seek),
        allow_data_in_error_(mem.moptions_.allow_data_in_errors),
        validation_callback_(ValidationCallback(mem)) {
    if (kind == kRangeDelEntries) {
      iter_ = mem.range_del_table_->GetIterator(arena);
    } else {
      assert(kind == kPointEntries);
      const bool dynamic_prefix =
          prefix_extractor_ != nullptr &&
          // NOTE: checking extractor equivalence when not pointer
          // equivalent is arguably too expensive for memtable
          prefix_extractor_ == cf_prefix_extractor &&
          GetIteratorPrefixMode(read_options,
                                /*has_prefix_extractor=*/true) ==
              IteratorPrefixMode::kPrefix;
      if (dynamic_prefix) {
        // Auto prefix mode is not implemented in memtable yet.
        bloom_ = mem.bloom_filter_.get();
      }
      iter_ = mem.table_->GetIteratorWithOptions(
          arena, MemTableRepIteratorOptions{/*dynamic_prefix=*/dynamic_prefix,
                                            /*pin_keys=*/read_options.pin_data,
                                            /*tailing=*/read_options.tailing});
#ifndef NDEBUG
      pin_keys_ = kUseCustomKeyStorage && read_options.pin_data;
#endif
    }
    assert(kUseCustomKeyStorage ==
           (kind == kPointEntries && mem.use_custom_key_storage_));
    status_.PermitUncheckedError();
  }
  // No copying allowed
  MemTableIteratorImpl(const MemTableIteratorImpl&) = delete;
  void operator=(const MemTableIteratorImpl&) = delete;
  MemTableIteratorImpl(MemTableIteratorImpl&&) = delete;
  void operator=(MemTableIteratorImpl&&) = delete;

  ~MemTableIteratorImpl() override {
#ifndef NDEBUG
    // Assert that the MemTableIterator is never deleted while
    // Pinning is Enabled.
    assert(!pinned_iters_mgr_ || !pinned_iters_mgr_->PinningEnabled());
#endif
    if (arena_mode_) {
      iter_->~Iterator();
    } else {
      delete iter_;
    }
    status_.PermitUncheckedError();
  }

#ifndef NDEBUG
  void SetPinnedItersMgr(PinnedIteratorsManager* pinned_iters_mgr) override {
    pinned_iters_mgr_ = pinned_iters_mgr;
  }
  PinnedIteratorsManager* pinned_iters_mgr_ = nullptr;
#endif

  bool Valid() const override {
    // If inner iter_ is not valid, then this iter should also not be valid.
    assert(iter_->Valid() || !(valid_ && status_.ok()));
    return valid_ && status_.ok();
  }

  void Seek(const Slice& k) override {
    PERF_TIMER_GUARD(seek_on_memtable_time);
    PERF_COUNTER_ADD(seek_on_memtable_count, 1);
    status_ = Status::OK();
    if (bloom_) {
      // iterator should only use prefix bloom filter
      Slice user_k_without_ts(ExtractUserKeyAndStripTimestamp(k, ts_sz_));
      if (prefix_extractor_->InDomain(user_k_without_ts)) {
        Slice prefix = prefix_extractor_->Transform(user_k_without_ts);
        if (!bloom_->MayContain(prefix)) {
          PERF_COUNTER_ADD(bloom_memtable_miss_count, 1);
          valid_ = false;
          return;
        } else {
          PERF_COUNTER_ADD(bloom_memtable_hit_count, 1);
        }
      }
    }
    if (validate_on_seek_) {
      SeekAndValidate(k);
    } else {
      iter_->Seek(k, nullptr);
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
  }
  void SeekForPrev(const Slice& k) override {
    PERF_TIMER_GUARD(seek_on_memtable_time);
    PERF_COUNTER_ADD(seek_on_memtable_count, 1);
    status_ = Status::OK();
    if (bloom_) {
      Slice user_k_without_ts(ExtractUserKeyAndStripTimestamp(k, ts_sz_));
      if (prefix_extractor_->InDomain(user_k_without_ts)) {
        if (!bloom_->MayContain(
                prefix_extractor_->Transform(user_k_without_ts))) {
          PERF_COUNTER_ADD(bloom_memtable_miss_count, 1);
          valid_ = false;
          return;
        } else {
          PERF_COUNTER_ADD(bloom_memtable_hit_count, 1);
        }
      }
    }
    if (validate_on_seek_) {
      SeekAndValidate(k);
    } else {
      iter_->Seek(k, nullptr);
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
    if (!Valid() && status().ok()) {
      SeekToLast();
    }
    while (Valid() && comparator_.comparator.Compare(k, key()) < 0) {
      Prev();
    }
  }
  void SeekToFirst() override {
    if (paranoid_memory_checks_) {
      status_ = iter_->SeekToFirstAndValidate(allow_data_in_error_);
    } else {
      status_ = Status::OK();
      iter_->SeekToFirst();
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
  }
  void SeekToLast() override {
    if (paranoid_memory_checks_) {
      status_ = iter_->SeekToLastAndValidate(allow_data_in_error_);
    } else {
      status_ = Status::OK();
      iter_->SeekToLast();
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
  }
  void Next() override {
    PERF_COUNTER_ADD(next_on_memtable_count, 1);
    assert(Valid());
    if (paranoid_memory_checks_) {
      status_ = iter_->NextAndValidate(allow_data_in_error_);
    } else {
      iter_->Next();
      TEST_SYNC_POINT_CALLBACK("MemTableIterator::Next:0", iter_);
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
  }
  bool NextAndGetResult(IterateResult* result) override {
    Next();
    bool is_valid = Valid();
    if (is_valid) {
      result->key = key();
      result->bound_check_result = IterBoundCheck::kUnknown;
      result->value_prepared = true;
    }
    return is_valid;
  }
  void Prev() override {
    PERF_COUNTER_ADD(prev_on_memtable_count, 1);
    assert(Valid());
    if (paranoid_memory_checks_) {
      status_ = iter_->PrevAndValidate(allow_data_in_error_);
    } else {
      iter_->Prev();
    }
    valid_ = iter_->Valid();
    VerifyEntryChecksum();
  }
  Slice key() const override {
    assert(Valid());
    if constexpr (kUseCustomKeyStorage) {
      return iter_->entry_view().internal_key;
    } else {
      return GetLengthPrefixedSlice(iter_->key());
    }
  }

  uint64_t write_unix_time() const override {
    assert(Valid());
    ParsedInternalKey pikey;
    Status s = ParseInternalKey(key(), &pikey, /*log_err_key=*/false);
    if (!s.ok()) {
      return std::numeric_limits<uint64_t>::max();
    } else if (kTypeValuePreferredSeqno == pikey.type) {
      return ParsePackedValueForWriteTime(value());
    } else if (!seqno_to_time_mapping_ || seqno_to_time_mapping_->Empty()) {
      return std::numeric_limits<uint64_t>::max();
    }
    return seqno_to_time_mapping_->GetProximalTimeBeforeSeqno(pikey.sequence);
  }

  Slice value() const override {
    assert(Valid());
    if constexpr (kUseCustomKeyStorage) {
      return GetLengthPrefixedSlice(iter_->entry_view().encoded_value);
    } else {
      Slice key_slice = GetLengthPrefixedSlice(iter_->key());
      return GetLengthPrefixedSlice(key_slice.data() + key_slice.size());
    }
  }

  Status status() const override { return status_; }

  bool IsKeyPinned() const override {
    // Encoded entries are pinned for the memtable's lifetime; a rep with custom
    // key storage may rebuild keys on each move, unless asked to pin them.
    if constexpr (kUseCustomKeyStorage) {
      assert(!pin_keys_ || iter_->IsKeyPinned());
      return iter_->IsKeyPinned();
    } else {
      return true;
    }
  }

  bool IsValuePinned() const override {
    // memtable value is always pinned, except if we allow inplace update.
    return value_pinned_;
  }

  bool IsValueMutable() const override { return !value_pinned_; }

 private:
  DynamicBloom* bloom_;
  const SliceTransform* const prefix_extractor_;
  const MemTable::KeyComparator comparator_;
  MemTableRep::Iterator* iter_;
  // The seqno to time mapping is owned by the SuperVersion.
  UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping_;
  Status status_;
  Logger* logger_;
  size_t ts_sz_;
  uint32_t protection_bytes_per_key_;
  bool valid_;
  bool value_pinned_;
  bool arena_mode_;
  const bool paranoid_memory_checks_;
  const bool validate_on_seek_;
  const bool allow_data_in_error_;
#ifndef NDEBUG
  // The rep iterator was created with MemTableRepIteratorOptions::pin_keys.
  bool pin_keys_ = false;
#endif
  // The memtable's checksum check, in the form the rep's
  // SeekAndValidate() or SeekWithEntryViewAndValidate() takes.
  const std::conditional_t<kUseCustomKeyStorage,
                           MemTableRep::EntryViewValidationCallback,
                           std::function<Status(const char*, bool)>>
      validation_callback_;

  static const auto& ValidationCallback(const MemTable& mem) {
    if constexpr (kUseCustomKeyStorage) {
      return mem.entry_view_validation_callback_;
    } else {
      return mem.key_validation_callback_;
    }
  }

  // A rep with custom key storage takes the checksum check as an EntryView.
  void SeekAndValidate(const Slice& k) {
    if constexpr (kUseCustomKeyStorage) {
      status_ = iter_->SeekWithEntryViewAndValidate(
          k, nullptr, allow_data_in_error_, paranoid_memory_checks_,
          validation_callback_);
    } else {
      status_ = iter_->SeekAndValidate(k, nullptr, allow_data_in_error_,
                                       paranoid_memory_checks_,
                                       validation_callback_);
    }
  }

  // Called on every positioning, so keep the checksums-off check small enough
  // to inline; the verification itself is out of line.
  void VerifyEntryChecksum() {
    if (protection_bytes_per_key_ > 0 && Valid()) {
      VerifyEntryChecksumSlow();
    }
  }
  void VerifyEntryChecksumSlow();
};

using MemTableIterator = MemTableIteratorImpl</*kUseCustomKeyStorage=*/false>;
using CustomKeyStorageMemTableIterator =
    MemTableIteratorImpl</*kUseCustomKeyStorage=*/true>;

// Runs only when Valid(), which requires status_.ok(), so status_ is assigned
// only when the check fails.
template <bool kUseCustomKeyStorage>
void MemTableIteratorImpl<kUseCustomKeyStorage>::VerifyEntryChecksumSlow() {
  Status s;
  if constexpr (kUseCustomKeyStorage) {
    s = MemTable::VerifyEntryChecksum(
        iter_->entry_view(), protection_bytes_per_key_, allow_data_in_error_);
  } else {
    s = MemTable::VerifyEntryChecksum(iter_->key(), protection_bytes_per_key_);
  }
  if (UNLIKELY(!s.ok())) {
    ROCKS_LOG_ERROR(logger_, "In MemtableIterator: %s", s.getState());
    status_ = std::move(s);
  }
}

InternalIterator* MemTable::NewIterator(
    const ReadOptions& read_options,
    UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping, Arena* arena,
    const SliceTransform* prefix_extractor, bool /*for_flush*/) {
  assert(arena != nullptr);
  if (use_custom_key_storage_) {
    void* mem =
        arena->AllocateAligned(sizeof(CustomKeyStorageMemTableIterator));
    return new (mem) CustomKeyStorageMemTableIterator(
        MemTableIteratorKind::kPointEntries, *this, read_options,
        seqno_to_time_mapping, arena, prefix_extractor);
  }
  auto mem = arena->AllocateAligned(sizeof(MemTableIterator));
  return new (mem)
      MemTableIterator(MemTableIterator::kPointEntries, *this, read_options,
                       seqno_to_time_mapping, arena, prefix_extractor);
}

// An iterator wrapper that wraps a MemTableIterator and logically strips each
// key's user-defined timestamp.
class TimestampStrippingIterator : public InternalIterator {
 public:
  TimestampStrippingIterator(
      MemTableIterator::Kind kind, const MemTable& memtable,
      const ReadOptions& read_options,
      UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping, Arena* arena,
      const SliceTransform* cf_prefix_extractor, size_t ts_sz)
      : arena_mode_(arena != nullptr), kind_(kind), ts_sz_(ts_sz) {
    assert(ts_sz_ != 0);
    if (kind == MemTableIterator::kPointEntries &&
        memtable.UseCustomKeyStorage()) {
      iter_ = NewIter<CustomKeyStorageMemTableIterator>(
          kind, memtable, read_options, seqno_to_time_mapping, arena,
          cf_prefix_extractor);
    } else {
      iter_ = NewIter<MemTableIterator>(kind, memtable, read_options,
                                        seqno_to_time_mapping, arena,
                                        cf_prefix_extractor);
    }
  }

  // No copying allowed
  TimestampStrippingIterator(const TimestampStrippingIterator&) = delete;
  void operator=(const TimestampStrippingIterator&) = delete;
  TimestampStrippingIterator(TimestampStrippingIterator&&) = delete;
  void operator=(TimestampStrippingIterator&&) = delete;

  ~TimestampStrippingIterator() override {
    if (arena_mode_) {
      iter_->~InternalIterator();
    } else {
      delete iter_;
    }
  }

  void SetPinnedItersMgr(PinnedIteratorsManager* pinned_iters_mgr) override {
    iter_->SetPinnedItersMgr(pinned_iters_mgr);
  }

  bool Valid() const override { return iter_->Valid(); }
  void Seek(const Slice& k) override {
    iter_->Seek(k);
    UpdateKeyAndValueBuffer();
  }
  void SeekForPrev(const Slice& k) override {
    iter_->SeekForPrev(k);
    UpdateKeyAndValueBuffer();
  }
  void SeekToFirst() override {
    iter_->SeekToFirst();
    UpdateKeyAndValueBuffer();
  }
  void SeekToLast() override {
    iter_->SeekToLast();
    UpdateKeyAndValueBuffer();
  }
  void Next() override {
    iter_->Next();
    UpdateKeyAndValueBuffer();
  }
  bool NextAndGetResult(IterateResult* result) override {
    iter_->Next();
    UpdateKeyAndValueBuffer();
    bool is_valid = Valid();
    if (is_valid) {
      result->key = key();
      result->bound_check_result = IterBoundCheck::kUnknown;
      result->value_prepared = true;
    }
    return is_valid;
  }
  void Prev() override {
    iter_->Prev();
    UpdateKeyAndValueBuffer();
  }
  Slice key() const override {
    assert(Valid());
    return key_buf_;
  }

  uint64_t write_unix_time() const override { return iter_->write_unix_time(); }
  Slice value() const override {
    if (kind_ == MemTableIterator::Kind::kRangeDelEntries) {
      return value_buf_;
    }
    return iter_->value();
  }
  Status status() const override { return iter_->status(); }
  bool IsKeyPinned() const override {
    // Key is only in a buffer that is updated in each iteration.
    return false;
  }
  bool IsValuePinned() const override {
    if (kind_ == MemTableIterator::Kind::kRangeDelEntries) {
      return false;
    }
    return iter_->IsValuePinned();
  }

 private:
  template <typename Iter>
  static InternalIterator* NewIter(
      MemTableIterator::Kind kind, const MemTable& memtable,
      const ReadOptions& read_options,
      UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping, Arena* arena,
      const SliceTransform* cf_prefix_extractor) {
    void* mem = arena ? arena->AllocateAligned(sizeof(Iter))
                      : operator new(sizeof(Iter));
    return new (mem) Iter(kind, memtable, read_options, seqno_to_time_mapping,
                          arena, cf_prefix_extractor);
  }

  void UpdateKeyAndValueBuffer() {
    key_buf_.clear();
    if (kind_ == MemTableIterator::Kind::kRangeDelEntries) {
      value_buf_.clear();
    }
    if (!Valid()) {
      return;
    }
    Slice original_key = iter_->key();
    ReplaceInternalKeyWithMinTimestamp(&key_buf_, original_key, ts_sz_);
    if (kind_ == MemTableIterator::Kind::kRangeDelEntries) {
      Slice original_value = iter_->value();
      AppendUserKeyWithMinTimestamp(&value_buf_, original_value, ts_sz_);
    }
  }
  bool arena_mode_;
  MemTableIterator::Kind kind_;
  size_t ts_sz_;
  InternalIterator* iter_;
  std::string key_buf_;
  std::string value_buf_;
};

InternalIterator* MemTable::NewTimestampStrippingIterator(
    const ReadOptions& read_options,
    UnownedPtr<const SeqnoToTimeMapping> seqno_to_time_mapping, Arena* arena,
    const SliceTransform* prefix_extractor, size_t ts_sz) {
  assert(arena != nullptr);
  auto mem = arena->AllocateAligned(sizeof(TimestampStrippingIterator));
  return new (mem) TimestampStrippingIterator(
      MemTableIterator::kPointEntries, *this, read_options,
      seqno_to_time_mapping, arena, prefix_extractor, ts_sz);
}

FragmentedRangeTombstoneIterator* MemTable::NewRangeTombstoneIterator(
    const ReadOptions& read_options, SequenceNumber read_seq,
    bool immutable_memtable, bool refresh_if_lagging) {
  if (read_options.ignore_range_deletions ||
      is_range_del_table_empty_.LoadRelaxed()) {
    return nullptr;
  }
  return NewRangeTombstoneIteratorInternal(
      read_options, read_seq, immutable_memtable, refresh_if_lagging);
}

// TODO: while this memtable has range tombstones, every in-place update pays
// for this lookup, and the first one after a new range tombstone rebuilds the
// fragmented tombstone list. Skipping the lookup when `entry_seq` is newer than
// every range tombstone here would help only keys whose entry was added after
// the last range tombstone, since an in-place update keeps the entry's
// sequence number. Revisit if in-place updates are combined with frequent
// range deletions.
bool MemTable::IsDeletedByRangeTombstone(const Slice& user_key,
                                         SequenceNumber entry_seq,
                                         SequenceNumber read_seq) {
  std::unique_ptr<FragmentedRangeTombstoneIterator> range_del_iter(
      NewRangeTombstoneIterator(ReadOptions(), read_seq,
                                /*immutable_memtable=*/false));
  return range_del_iter != nullptr &&
         range_del_iter->MaxCoveringTombstoneSeqnum(user_key) > entry_seq;
}

FragmentedRangeTombstoneIterator*
MemTable::NewTimestampStrippingRangeTombstoneIterator(
    const ReadOptions& read_options, SequenceNumber read_seq, size_t ts_sz) {
  if (read_options.ignore_range_deletions ||
      is_range_del_table_empty_.LoadRelaxed()) {
    return nullptr;
  }
  if (!timestamp_stripping_fragmented_range_tombstone_list_) {
    // TODO: plumb Env::IOActivity, Env::IOPriority
    auto* unfragmented_iter = new TimestampStrippingIterator(
        MemTableIterator::kRangeDelEntries, *this, ReadOptions(),
        /*seqno_to_time_mapping*/ nullptr, /* arena */ nullptr,
        /* prefix_extractor */ nullptr, ts_sz);

    timestamp_stripping_fragmented_range_tombstone_list_ =
        std::make_unique<FragmentedRangeTombstoneList>(
            std::unique_ptr<InternalIterator>(unfragmented_iter),
            comparator_.comparator);
  }
  return new FragmentedRangeTombstoneIterator(
      timestamp_stripping_fragmented_range_tombstone_list_.get(),
      comparator_.comparator, read_seq, read_options.timestamp);
}

FragmentedRangeTombstoneIterator* MemTable::NewRangeTombstoneIteratorInternal(
    const ReadOptions& read_options, SequenceNumber read_seq,
    bool immutable_memtable, bool refresh_if_lagging) {
  if (immutable_memtable) {
    // Note that caller should already have verified that
    // !is_range_del_table_empty_
    assert(IsFragmentedRangeTombstonesConstructed());
    return new FragmentedRangeTombstoneIterator(
        fragmented_range_tombstone_list_.get(), comparator_.comparator,
        read_seq, read_options.timestamp);
  }

  const bool rebuild_cache =
      refresh_if_lagging && range_tombstone_cache_may_lag_.Load();
  std::shared_ptr<FragmentedRangeTombstoneListCache> cache =
      rebuild_cache ? InvalidateRangeTombstoneCache()
                    : AtomicSharedPtrLoad(cached_range_tombstone_.Access(),
                                          std::memory_order_acquire);
  // construct fragmented tombstone list if necessary
  if (!cache->initialized.load(std::memory_order_acquire)) {
    cache->reader_mutex.lock();
    if (!cache->tombstones) {
      TEST_SYNC_POINT(
          "MemTable::NewRangeTombstoneIterator:BuildRangeTombstoneList");
      auto* unfragmented_iter = new MemTableIterator(
          MemTableIterator::kRangeDelEntries, *this, read_options);
      cache->tombstones.reset(new FragmentedRangeTombstoneList(
          std::unique_ptr<InternalIterator>(unfragmented_iter),
          comparator_.comparator));
      cache->initialized.store(true, std::memory_order_release);
    }
    cache->reader_mutex.unlock();
  }

  auto* fragmented_iter = new FragmentedRangeTombstoneIterator(
      cache, comparator_.comparator, read_seq, read_options.timestamp);
  return fragmented_iter;
}

std::shared_ptr<FragmentedRangeTombstoneListCache>
MemTable::InvalidateRangeTombstoneCache() {
  auto cache = std::make_shared<FragmentedRangeTombstoneListCache>();
  std::lock_guard<std::mutex> lock(range_del_mutex_);
  for (size_t i = 0; i < cached_range_tombstone_.Size(); ++i) {
    // Each core owns a separate shared_ptr to the cache. Readers retain that
    // core's wrapper so their reference-count updates stay local to the core.
    auto local_ref = std::make_shared<
        const std::shared_ptr<FragmentedRangeTombstoneListCache>>(cache);
    std::shared_ptr<FragmentedRangeTombstoneListCache> aliased_ptr(local_ref,
                                                                   cache.get());
    // Pair with acquire loads so readers can use the cache outside this mutex.
    AtomicSharedPtrStore(cached_range_tombstone_.AccessAtCore(i),
                         std::move(aliased_ptr), std::memory_order_release);
  }
  return cache;
}

void MemTable::ConstructFragmentedRangeTombstones() {
  // There should be no concurrent Construction.
  // We could also check fragmented_range_tombstone_list_ to avoid repeate
  // constructions. We just construct them here again to be safe.
  if (!is_range_del_table_empty_.LoadRelaxed()) {
    // TODO: plumb Env::IOActivity, Env::IOPriority
    auto* unfragmented_iter = new MemTableIterator(
        MemTableIterator::kRangeDelEntries, *this, ReadOptions());

    fragmented_range_tombstone_list_ =
        std::make_unique<FragmentedRangeTombstoneList>(
            std::unique_ptr<InternalIterator>(unfragmented_iter),
            comparator_.comparator);
  }
}

bool MemTable::AddLogicallyRedundantRangeTombstone(
    SequenceNumber seq, const Slice& start_key, const Slice& end_key,
    uint64_t version_number, port::RWMutex& ingest_sst_lock) {
  // An empty range tombstone covers no key. The flush counts it as an input
  // entry, but the range tombstone fragmenter drops it. If the flushed
  // memtables hold nothing else, the flush writes no file and reads back 0
  // entries, and with flush_verify_memtable_count (on by default) it fails
  // with Corruption. The caller skips empty ranges.
  assert(comparator_.comparator.user_comparator()->Compare(start_key, end_key) <
         0);
  // Fast path: skip if already immutable.
  if (is_immutable_.LoadRelaxed()) {
    return false;
  }

#ifndef NDEBUG
  std::pair<Slice, Slice> range{start_key, end_key};
  TEST_SYNC_POINT_CALLBACK(
      "MemTable::AddLogicallyRedundantRangeTombstone:AddRange", &range);
#endif  // !NDEBUG

  // Prevents racing with MarkImmutable()
  ReadLock rl(&immutable_mutex_);
  if (is_immutable_.LoadRelaxed()) {
    return false;
  }

  // Range tombstone reads have an assumption that all levels below it have a
  // LOWER seqno than it, so it is safe to skip reading files. Normally, this is
  // true, but range tombstone conversion creates an exception.
  //
  // The inserted range tombstone uses iterator seqno. There are guards to
  // ensure that we only insert it if it is within current memtable's bounds,
  // BUT an external file ingestion can break that still, as the newly ingested
  // L0 file will be assigned a higher seqno than an earlier iterator.
  //
  // So the solution here is to use a RW lock + ingest seqno to gate range
  // tombstone conversions. An added side effect is also we can no longer insert
  // to memtables while a file ingestion is in progress, which is an expectation
  // of file ingestion. Note we expect this insertion to be rare, and we do not
  // want to limit concurrent external file ingestions so the conversion path
  // uses a write lock while the ingestion path uses a read lock.
  TryWriteLock ingest_wl(&ingest_sst_lock);
  if (!ingest_wl.OwnsLock()) {
    return false;
  }
  // After ingestion releases its read lock, an iterator with an older
  // snapshot could still try to convert a tombstone whose seq sits
  // below the just-ingested file's seq. The barrier persists past the end
  // of the ingestion that bumped it and refuses such inserts. The barrier is
  // at least the largest seqno of the ingested files (one that the ingestion
  // assigned, or one that a DB-generated file kept; see
  // ingest_seqno_barrier_), so an insert at the barrier is refused too: the
  // new tombstone must have a larger seqno than every entry of the ingested
  // file, which is an older sorted run (see the comment above).
  if (seq <= ingest_seqno_barrier_.LoadRelaxed()) {
    return false;
  }
  // The iterator's Version predates an ingestion, so the deleted run it saw
  // can surround ingested keys that it cannot see. Or its Version predates a
  // file drop, so the run can hold point tombstones of a dropped file, whose
  // older keys came back with the drop (see
  // DBImpl::RaiseVersionBarrierAfterFileDrop()).
  if (version_number < ingest_version_barrier_.LoadRelaxed()) {
    return false;
  }

  if (!is_range_del_table_empty_.LoadRelaxed()) {
    // Probing the raw skiplist avoids cache rebuilds and finds conversions
    // that skipped cache invalidation.
    // Deduplication is best effort. Start at the candidate or its predecessor
    // and limit the forward walk to bound work under the conversion lock.
    constexpr int kMaxEntriesToCheck = 5;
    const Comparator* ucmp = comparator_.comparator.user_comparator();
    IterKey lookup;
    lookup.SetInternalKey(start_key, seq, kTypeRangeDeletion);
    MemTableIterator iter(MemTableIterator::kRangeDelEntries, *this,
                          ReadOptions());
    iter.SeekForPrev(lookup.GetInternalKey());
    if (!iter.Valid() && iter.status().ok()) {
      iter.SeekToFirst();
    }
    for (int remaining = kMaxEntriesToCheck; iter.Valid(); iter.Next()) {
      const Slice key = iter.key();
      const int start_cmp = ucmp->Compare(ExtractUserKey(key), start_key);
      if (start_cmp > 0) {
        break;
      }
      // The skiplist rejects the same start and sequence even if the ends
      // differ. Avoid allocating a node for that case as well.
      const SequenceNumber existing_seq = GetInternalKeySeqno(key);
      if (existing_seq <= seq &&
          ((start_cmp == 0 && existing_seq == seq) ||
           ucmp->CompareWithoutTimestamp(iter.value(), end_key) >= 0)) {
        return false;
      }
      if (--remaining == 0) {
        break;
      }
    }
    if (!iter.status().ok()) {
      return false;
    }
  }

  const uint32_t invalidation_threshold =
      range_tombstone_conversion_cache_invalidation_threshold_.LoadRelaxed();
  const bool invalidate_cache = invalidation_threshold == 0 ||
                                NumRangeDeletion() < invalidation_threshold;

  MemTablePostProcessInfo post_process_info;
  Status s = Add(seq, kTypeRangeDeletion, start_key, end_key,
                 nullptr /* kv_prot_info */, true /* allow_concurrent */,
                 &post_process_info, invalidate_cache, nullptr /* hint */);
  if (s.ok()) {
    BatchPostProcess(post_process_info);
    // Publish before releasing the ingestion write lock so overlap checks
    // holding the read lock see that invalidation was skipped.
    if (!invalidate_cache && !range_tombstone_cache_may_lag_.LoadRelaxed()) {
      range_tombstone_cache_may_lag_.Store(true);
    }
    return true;
  }
  return false;
}

void MemTable::BumpIngestSeqnoBarrier(SequenceNumber y) {
  if (ingest_seqno_barrier_.LoadRelaxed() < y) {
    ingest_seqno_barrier_.StoreRelaxed(y);
  }
}

void MemTable::BumpIngestVersionBarrier(uint64_t version_number) {
  if (ingest_version_barrier_.LoadRelaxed() < version_number) {
    ingest_version_barrier_.StoreRelaxed(version_number);
  }
}

port::RWMutex* MemTable::GetLock(const Slice& key) {
  return &locks_[GetSliceRangedNPHash(key, locks_.size())];
}

ReadOnlyMemTable::MemTableStats MemTable::ApproximateStats(
    const Slice& start_ikey, const Slice& end_ikey) {
  uint64_t entry_count = table_->ApproximateNumEntries(start_ikey, end_ikey);
  entry_count += range_del_table_->ApproximateNumEntries(start_ikey, end_ikey);
  if (entry_count == 0) {
    return {0, 0};
  }
  uint64_t n = num_entries_.LoadRelaxed();
  if (n == 0) {
    return {0, 0};
  }
  if (entry_count > n) {
    // (range_del_)table_->ApproximateNumEntries() is just an estimate so it can
    // be larger than actual entries we have. Cap it to entries we have to limit
    // the inaccuracy.
    entry_count = n;
  }
  uint64_t data_size = data_size_.LoadRelaxed();
  return {entry_count * (data_size / n), entry_count};
}

Status MemTable::VerifyEncodedEntry(Slice encoded,
                                    const ProtectionInfoKVOS64& kv_prot_info) {
  uint32_t ikey_len = 0;
  if (!GetVarint32(&encoded, &ikey_len)) {
    return Status::Corruption("Unable to parse internal key length");
  }
  if (ikey_len < 8 + ts_sz_) {
    return Status::Corruption("Internal key length too short");
  }
  if (ikey_len > encoded.size()) {
    return Status::Corruption("Internal key length too long");
  }
  uint32_t value_len = 0;
  const size_t user_key_len = ikey_len - 8;
  Slice key(encoded.data(), user_key_len);
  encoded.remove_prefix(user_key_len);

  uint64_t packed = DecodeFixed64(encoded.data());
  ValueType value_type = kMaxValue;
  SequenceNumber sequence_number = kMaxSequenceNumber;
  UnPackSequenceAndType(packed, &sequence_number, &value_type);
  encoded.remove_prefix(8);

  if (!GetVarint32(&encoded, &value_len)) {
    return Status::Corruption("Unable to parse value length");
  }
  if (value_len < encoded.size()) {
    return Status::Corruption("Value length too short");
  }
  if (value_len > encoded.size()) {
    return Status::Corruption("Value length too long");
  }
  Slice value(encoded.data(), value_len);

  return kv_prot_info.StripS(sequence_number)
      .StripKVO(key, value, value_type)
      .GetStatus();
}

Status MemTable::VerifyUpdatedEntry(const MemTableRep::Iterator& iter,
                                    const Slice& internal_key,
                                    const Slice& value,
                                    const ProtectionInfoKVOS64& kv_prot_info) {
  if (!use_custom_key_storage_) {
    // Check the encoded entry, from its start to the value's end, as Add()
    // does.
    const char* entry = iter.key();
    const size_t entry_len =
        lossless_cast<size_t>(value.data() + value.size() - entry);
    return VerifyEncodedEntry(Slice(entry, entry_len), kv_prot_info);
  }
  // A rep with custom key storage keeps the key apart from the encoded value.
  ValueType type;
  SequenceNumber seq;
  UnPackSequenceAndType(ExtractInternalKeyFooter(internal_key), &seq, &type);
  return kv_prot_info.StripS(seq)
      .StripKVO(ExtractUserKey(internal_key), value, type)
      .GetStatus();
}

void MemTable::UpdateEntryChecksum(const ProtectionInfoKVOS64* kv_prot_info,
                                   const Slice& key, const Slice& value,
                                   ValueType type, SequenceNumber s,
                                   char* checksum_ptr) {
  if (moptions_.protection_bytes_per_key == 0) {
    return;
  }

  if (kv_prot_info == nullptr) {
    ProtectionInfo64()
        .ProtectKVO(key, value, type)
        .ProtectS(s)
        .Encode(static_cast<uint8_t>(moptions_.protection_bytes_per_key),
                checksum_ptr);
  } else {
    kv_prot_info->Encode(
        static_cast<uint8_t>(moptions_.protection_bytes_per_key), checksum_ptr);
  }
}

// The rep keeps the key; the arena entry holds only the encoded value.
Status MemTable::AddWithCustomKeyStorage(
    SequenceNumber s, ValueType type, const Slice& key, const Slice& value,
    const ProtectionInfoKVOS64* kv_prot_info, KeyHandle* handle, Slice* encoded,
    const char** stored_timestamp) {
  const uint32_t val_size = static_cast<uint32_t>(value.size());
  const uint32_t encoded_value_len =
      VarintLength(val_size) + val_size + moptions_.protection_bytes_per_key;
  char* encoded_value_buf = nullptr;
  *handle = table_->AllocateValueForKey(key, PackSequenceAndType(s, type),
                                        encoded_value_len, &encoded_value_buf,
                                        stored_timestamp);
  if (ts_sz_ > 0 && *stored_timestamp == nullptr) {
    return Status::NotSupported(
        "A memtable rep with custom key storage did not report where it keeps "
        "the key's user-defined timestamp");
  }
  char* p = EncodeVarint32(encoded_value_buf, val_size);
  memcpy(p, value.data(), val_size);
  // The entry checksum and the protection info below cover the caller's key
  // and the copied value, not the rep's copy of the key (see "Write-time
  // protection" in MemTableRep::UseCustomKeyStorage()).
  UpdateEntryChecksum(kv_prot_info, key, value, type, s, p + val_size);
  // The value length and value, without checksum bytes (also what the
  // MemTable::Add:BeforeReturn:Encoded sync point gets).
  *encoded = Slice(encoded_value_buf,
                   encoded_value_len - moptions_.protection_bytes_per_key);
  if (kv_prot_info != nullptr) {
    return kv_prot_info->StripS(s)
        .StripKVO(key, GetLengthPrefixedSlice(encoded_value_buf), type)
        .GetStatus();
  }
  return Status::OK();
}

Status MemTable::Add(SequenceNumber s, ValueType type,
                     const Slice& key, /* user key */
                     const Slice& value,
                     const ProtectionInfoKVOS64* kv_prot_info,
                     bool allow_concurrent,
                     MemTablePostProcessInfo* post_process_info,
                     bool invalidate_range_tombstone_cache, void** hint) {
  // Format of an entry is concatenation of:
  //  key_size     : varint32 of internal_key.size()
  //  key bytes    : char[internal_key.size()]
  //  value_size   : varint32 of value.size()
  //  value bytes  : char[value.size()]
  //  checksum     : char[moptions_.protection_bytes_per_key]
  // For a rep with custom key storage (use_custom_key_storage_), the rep stores
  // the internal key, and the arena buffer holds only value_size, value bytes
  // and checksum: the encoded value (see MemTableRep::EntryView).
  uint32_t key_size = static_cast<uint32_t>(key.size());
  uint32_t val_size = static_cast<uint32_t>(value.size());
  uint32_t internal_key_size = key_size + 8;
  const uint32_t encoded_len = VarintLength(internal_key_size) +
                               internal_key_size + VarintLength(val_size) +
                               val_size + moptions_.protection_bytes_per_key;
  char* buf = nullptr;
  std::unique_ptr<MemTableRep>& table =
      type == kTypeRangeDeletion ? range_del_table_ : table_;
  // Range deletion table always uses SkipList, which supports concurrent
  // inserts. Inserts must be made concurrent because
  // AddLogicallyRedundantRangeTombstone can also insert range tombstones.
  assert(type != kTypeRangeDeletion || allow_concurrent);

  KeyHandle handle;
  Slice key_slice;
  // For a rep with custom key storage: where the rep keeps the key's
  // timestamp, if any (key_slice is the caller's buffer, freed after the
  // write).
  const char* stored_timestamp = nullptr;
  Slice encoded;
  if (use_custom_key_storage_ && table == table_) {
    // Only the point-key table can use custom key storage: range deletions
    // always go to range_del_table_, a skip list. key_slice is then the
    // caller's key, which is freed after the write (see the insert-hint check
    // below). Separate local outputs keep this branch's cost off the
    // encoded-entry path.
    KeyHandle custom_handle = nullptr;
    Slice custom_encoded_value;
    Status status = AddWithCustomKeyStorage(
        s, type, key, value, kv_prot_info, &custom_handle,
        &custom_encoded_value, &stored_timestamp);
    if (!status.ok()) {
      return status;
    }
    handle = custom_handle;
    key_slice = key;
    encoded = custom_encoded_value;
  } else {
    handle = table->Allocate(encoded_len, &buf);

    char* p = EncodeVarint32(buf, internal_key_size);
    memcpy(p, key.data(), key_size);
    key_slice = Slice(p, key_size);
    p += key_size;
    EncodeFixed64(p, PackSequenceAndType(s, type));
    p += 8;
    p = EncodeVarint32(p, val_size);
    memcpy(p, value.data(), val_size);
    assert(
        (unsigned)(p + val_size - buf + moptions_.protection_bytes_per_key) ==
        (unsigned)encoded_len);

    UpdateEntryChecksum(kv_prot_info, key, value, type, s,
                        buf + encoded_len - moptions_.protection_bytes_per_key);
    encoded = Slice(buf, encoded_len - moptions_.protection_bytes_per_key);
    if (kv_prot_info != nullptr) {
      TEST_SYNC_POINT_CALLBACK("MemTable::Add:Encoded", &encoded);
      Status status = VerifyEncodedEntry(encoded, *kv_prot_info);
      if (!status.ok()) {
        return status;
      }
    }
  }

  Slice key_without_ts = StripTimestampFromUserKey(key, ts_sz_);
  bool activate_flush_initiator = false;

  if (!allow_concurrent) {
    // Extract prefix for insert with hint. Hints are for point key table
    // (`table_`) only, not `range_del_table_`. Reps with custom key storage are
    // excluded: their `key_slice` aliases the caller's key buffer, which is
    // freed after the write, so the prefix stored in `insert_hints_` would
    // dangle. The hint is only a lookup optimization, so skipping it is safe.
    if (table == table_ && insert_with_hint_prefix_extractor_ != nullptr &&
        !use_custom_key_storage_ &&
        insert_with_hint_prefix_extractor_->InDomain(key_slice)) {
      Slice prefix = insert_with_hint_prefix_extractor_->Transform(key_slice);
      bool res = table->InsertKeyWithHint(handle, &insert_hints_[prefix]);
      if (UNLIKELY(!res)) {
        return Status::TryAgain("key+seq exists");
      }
    } else {
      bool res = table->InsertKey(handle);
      if (UNLIKELY(!res)) {
        return Status::TryAgain("key+seq exists");
      }
    }

    // Use atomic FetchAdd because even though this write path is serialized
    // (non-concurrent), these counters may be concurrently modified by
    // BatchPostProcess() (e.g., from AddLogicallyRedundantRangeTombstone
    // called on a read path).
    activate_flush_initiator = num_entries_.FetchAddRelaxed(1) == 0;
    // data_size_ counts the logical encoded size for every rep, so size
    // estimates (ApproximateStats) and flush statistics do not depend on how
    // the rep stores keys. Memory is accounted separately: the arena is charged
    // to the WriteBufferManager, and the rep's ApproximateMemoryUsage() is
    // counted in the memtable's memory usage (the flush trigger,
    // MemoryAllocatedBytes() for memtable history trimming, and the size
    // properties) but not charged to the WriteBufferManager.
    data_size_.FetchAddRelaxed(encoded_len);
    if (type == kTypeDeletion || type == kTypeSingleDeletion ||
        type == kTypeDeletionWithTimestamp) {
      num_deletes_.FetchAddRelaxed(1);
    } else if (type == kTypeRangeDeletion) {
      num_range_deletes_.FetchAddRelaxed(1);
    }

    if (bloom_filter_ && prefix_extractor_ &&
        prefix_extractor_->InDomain(key_without_ts)) {
      bloom_filter_->Add(prefix_extractor_->Transform(key_without_ts));
    }
    if (bloom_filter_ && moptions_.memtable_whole_key_filtering) {
      bloom_filter_->Add(key_without_ts);
    }

    assert(post_process_info == nullptr);
    UpdateFlushState();
  } else {
    bool res = (hint == nullptr)
                   ? table->InsertKeyConcurrently(handle)
                   : table->InsertKeyWithHintConcurrently(handle, hint);
    if (UNLIKELY(!res)) {
      return Status::TryAgain("key+seq exists");
    }

    assert(post_process_info != nullptr);
    post_process_info->num_entries++;
    post_process_info->data_size += encoded_len;
    if (type == kTypeDeletion || type == kTypeSingleDeletion ||
        type == kTypeDeletionWithTimestamp) {
      post_process_info->num_deletes++;
    }

    if (bloom_filter_ && prefix_extractor_ &&
        prefix_extractor_->InDomain(key_without_ts)) {
      bloom_filter_->AddConcurrently(
          prefix_extractor_->Transform(key_without_ts));
    }
    if (bloom_filter_ && moptions_.memtable_whole_key_filtering) {
      bloom_filter_->AddConcurrently(key_without_ts);
    }
  }

  // In the non-concurrent path, sequence numbers are non-decreasing.
  assert(allow_concurrent || first_seqno_ == 0 || s >= first_seqno_);

  // Atomically update first_seqno_ and earliest_seqno_.
  uint64_t cur_seq_num = first_seqno_.load(std::memory_order_relaxed);
  while ((cur_seq_num == 0 || s < cur_seq_num) &&
         !first_seqno_.compare_exchange_weak(cur_seq_num, s)) {
  }
  uint64_t cur_earliest_seqno = earliest_seqno_.load(std::memory_order_relaxed);
  while ((cur_earliest_seqno == kMaxSequenceNumber || s < cur_earliest_seqno) &&
         !earliest_seqno_.compare_exchange_weak(cur_earliest_seqno, s)) {
  }
  if (activate_flush_initiator) {
    mem_tracker_.ActivateFlushInitiator();
  }
  if (ts_sz_ > 0) {
    MaybeUpdateNewestUDT(stored_timestamp != nullptr
                             ? stored_timestamp
                             : key_slice.data() + key_slice.size() - ts_sz_);
  }
  if (type == kTypeRangeDeletion) {
    if (allow_concurrent) {
      post_process_info->num_range_deletes++;
    }
    if (invalidate_range_tombstone_cache) {
      // Readers may see the old cache during invalidation because a user-issued
      // range deletion's sequence number is published after invalidation.
      InvalidateRangeTombstoneCache();
    }
    is_range_del_table_empty_.StoreRelaxed(false);
  }
  UpdateOldestKeyTime();
  TEST_SYNC_POINT_CALLBACK("MemTable::Add:BeforeReturn:Encoded", &encoded);
  return Status::OK();
}

// Callback from MemTable::Get()
namespace {

struct Saver {
  Status* status;
  const LookupKey* key;
  bool* found_final_value;  // Is value set correctly? Used by KeyMayExist
  bool* merge_in_progress;
  std::string* value;
  PinnableWideColumns* columns;
  SequenceNumber seq;
  std::string* timestamp;
  const MergeOperator* merge_operator;
  // the merge operations encountered;
  MergeContext* merge_context;
  SequenceNumber max_covering_tombstone_seq;
  MemTable* mem;
  Logger* logger;
  Statistics* statistics;
  bool inplace_update_support;
  bool do_merge;
  SystemClock* clock;
  const BlobFetcher* blob_fetcher;

  ReadCallback* callback_;
  bool* is_blob_index;
  bool allow_data_in_errors;
  uint32_t protection_bytes_per_key;
  // MultiGet's per-key result. Single-key Get stores its result on callback_.
  bool* newer_version_present;
  bool CheckCallback(SequenceNumber _seq) {
    if (callback_) {
      return callback_->IsVisible(_seq);
    }
    return true;
  }
};

// Handles a blob reference in the memtable that is the base value of a merge
// read. Blob direct write puts these references into the memtable before
// flush, and its read paths pass `s->blob_fetcher`, which can also read blob
// files that direct write still has open. A Get applies the merge operands to
// the fetched base value. GetMergeOperands() (`s->do_merge` false) returns the
// fetched base value as the oldest operand, or as the only operand when no
// merge operand is on top, without merging.
//
// A lookup that needs only the sequence number, such as
// GetLatestSequenceForKey(), passes no value and no columns. It skips the blob
// read, because HandleTypeValue() then does not use the base value.
//
// `stored_user_key` is the user key of the memtable entry. The blob file
// records the key that was written, and the blob read checks that key byte by
// byte when checksums are verified. The lookup key can differ in its bytes
// and still compare equal, so it would fail that check. The merge operator
// still gets the lookup key, as for any other base value.
void HandleBlobIndexMergeBase(Saver* s, const Slice& stored_user_key,
                              const Slice& blob_index) {
  assert(s->blob_fetcher != nullptr);

  PinnableSlice base_value;
  if (!s->do_merge || s->value != nullptr || s->columns != nullptr) {
    *(s->status) = s->blob_fetcher->FetchBlob(
        stored_user_key, blob_index, nullptr /* prefetch_buffer */, &base_value,
        nullptr /* bytes_read */);
    if (!s->status->ok()) {
      return;
    }
  }

  // `base_value` lives on this stack frame, so a GetMergeOperands() operand
  // must be copied instead of pinned.
  ReadOnlyMemTable::HandleTypeValue(
      s->key->user_key(), base_value, false /* value_pinned */, s->do_merge,
      *(s->merge_in_progress), s->merge_context, s->merge_operator, s->clock,
      s->statistics, s->logger, s->status, s->value, s->columns,
      s->is_blob_index);
}
}  // anonymous namespace

// Refer to comments under MemTable::Add() for entry format.
static MemTableRep::EntryView ToEntryView(const char* entry) {
  uint32_t key_length = 0;
  const char* key_ptr = GetVarint32Ptr(entry, entry + 5, &key_length);
  return {Slice(key_ptr, key_length), key_ptr + key_length};
}

static const MemTableRep::EntryView& ToEntryView(
    const MemTableRep::EntryView& entry) {
  return entry;
}

// The point-read callback. kUseCustomKeyStorage means the same as for
// MemTableIteratorImpl: SaveValue<false> reads an encoded entry, and
// SaveValue<true> an EntryView from a rep with custom key storage. Each
// instantiation is passed as the callback itself, so the default path has no
// extra call.
template <bool kUseCustomKeyStorage>
static bool SaveValue(
    void* arg, std::conditional_t<kUseCustomKeyStorage,
                                  const MemTableRep::EntryView&, const char*>
                   raw_entry) {
  Saver* s = static_cast<Saver*>(arg);
  const MemTableRep::EntryView& entry = ToEntryView(raw_entry);
  assert(s != nullptr);
  assert(!s->value || !s->columns);
  assert(!*(s->found_final_value));
  assert(s->status->ok() || s->status->IsMergeInProgress());

  MergeContext* merge_context = s->merge_context;
  SequenceNumber max_covering_tombstone_seq = s->max_covering_tombstone_seq;
  const MergeOperator* merge_operator = s->merge_operator;

  assert(merge_context != nullptr);

  // Check that it belongs to same user key.
  const size_t key_length = entry.internal_key.size();
  const char* key_ptr = entry.internal_key.data();
  assert(key_length >= 8);
  Slice user_key_slice = Slice(key_ptr, key_length - 8);
  const Comparator* user_comparator =
      s->mem->GetInternalKeyComparator().user_comparator();
  size_t ts_sz = user_comparator->timestamp_size();
  if (ts_sz && s->timestamp && max_covering_tombstone_seq > 0) {
    // timestamp should already be set to range tombstone timestamp
    assert(s->timestamp->size() == ts_sz);
  }
  if (user_comparator->EqualWithoutTimestamp(user_key_slice,
                                             s->key->user_key())) {
    // Correct user key
    if constexpr (!kUseCustomKeyStorage) {
      TEST_SYNC_POINT_CALLBACK("Memtable::SaveValue:Found:entry", &raw_entry);
    }
    std::optional<ReadLock> read_lock;
    if (s->inplace_update_support) {
      read_lock.emplace(s->mem->GetLock(s->key->user_key()));
    }

    if (s->protection_bytes_per_key > 0) {
      *(s->status) = MemTable::VerifyEntryChecksum(
          entry, s->protection_bytes_per_key, s->allow_data_in_errors);
      if (!s->status->ok()) {
        *(s->found_final_value) = true;
        ROCKS_LOG_ERROR(s->logger, "In SaveValue: %s", s->status->getState());
        // Memtable entry corrupted
        return false;
      }
    }

    const uint64_t tag = DecodeFixed64(key_ptr + key_length - 8);
    ValueType type;
    SequenceNumber seq;
    UnPackSequenceAndType(tag, &seq, &type);
    if (UNLIKELY(
            s->callback_ != nullptr &&
            s->callback_->NeedToTrackNewerVersions(s->newer_version_present))) {
      s->callback_->MaybeRecordNewerVersion(seq, type,
                                            s->newer_version_present);
    }
    // If the value is not in the snapshot, skip it
    if (!s->CheckCallback(seq)) {
      return true;  // to continue to the next seq
    }

    if (s->seq == kMaxSequenceNumber) {
      s->seq = seq;
      if (s->seq > max_covering_tombstone_seq) {
        if (ts_sz && s->timestamp != nullptr) {
          // `timestamp` was set to range tombstone's timestamp before
          // `SaveValue` is ever called. This key has a higher sequence number
          // than range tombstone, and is the key with the highest seqno across
          // all keys with this user_key, so we update timestamp here.
          Slice ts = ExtractTimestampFromUserKey(user_key_slice, ts_sz);
          s->timestamp->assign(ts.data(), ts_sz);
        }
      } else {
        s->seq = max_covering_tombstone_seq;
      }
    }

    if (ts_sz > 0 && s->timestamp != nullptr) {
      if (!s->timestamp->empty()) {
        assert(ts_sz == s->timestamp->size());
      }
      // TODO optimize for smaller size ts
      const std::string kMaxTs(ts_sz, '\xff');
      if (s->timestamp->empty() ||
          user_comparator->CompareTimestamp(*(s->timestamp), kMaxTs) == 0) {
        Slice ts = ExtractTimestampFromUserKey(user_key_slice, ts_sz);
        s->timestamp->assign(ts.data(), ts_sz);
      }
    }

    if ((type == kTypeValue || type == kTypeMerge || type == kTypeBlobIndex ||
         type == kTypeWideColumnEntity || type == kTypeDeletion ||
         type == kTypeSingleDeletion || type == kTypeDeletionWithTimestamp ||
         type == kTypeValuePreferredSeqno) &&
        max_covering_tombstone_seq > seq) {
      type = kTypeRangeDeletion;
    }
    switch (type) {
      case kTypeBlobIndex: {
        // Reads that can see blob direct write data pass a blob fetcher, so
        // they read the base value of a merge here. The stacked BlobDB passes
        // no blob fetcher and does not support merge.
        if (s->blob_fetcher != nullptr &&
            (!s->do_merge || *(s->merge_in_progress))) {
          Slice blob_index = GetLengthPrefixedSlice(entry.encoded_value);
          // The blob read can do file I/O, so it must not hold the lock that
          // in-place updates of this key take. Copy the blob reference first,
          // because an in-place update can rewrite the entry's value bytes
          // once the lock is released. The key bytes of an entry never change.
          std::string blob_index_copy;
          if (read_lock.has_value()) {
            blob_index_copy.assign(blob_index.data(), blob_index.size());
            blob_index = blob_index_copy;
            read_lock.reset();
          }
          HandleBlobIndexMergeBase(s, user_key_slice, blob_index);
          // The base value ends the lookup. If the blob read failed, the
          // lookup still ends here and returns that error, because older
          // entries of the key must not be read in place of this base value.
          *(s->found_final_value) = true;
          return false;
        }

        if (!s->do_merge) {
          *(s->status) = Status::NotSupported(
              "GetMergeOperands not supported by stacked BlobDB");
          *(s->found_final_value) = true;
          return false;
        }

        if (*(s->merge_in_progress)) {
          *(s->status) = Status::NotSupported(
              "Merge operator not supported by stacked BlobDB");
          *(s->found_final_value) = true;
          return false;
        }

        if (s->is_blob_index == nullptr) {
          ROCKS_LOG_ERROR(s->logger, "Encountered unexpected blob index.");
          *(s->status) = Status::NotSupported(
              "Encountered unexpected blob index. Please open DB with "
              "ROCKSDB_NAMESPACE::blob_db::BlobDB.");
          *(s->found_final_value) = true;
          return false;
        }

        Slice v = GetLengthPrefixedSlice(entry.encoded_value);

        *(s->status) = Status::OK();

        if (s->value) {
          s->value->assign(v.data(), v.size());
        } else if (s->columns) {
          s->columns->SetPlainValue(v);
        }

        *(s->found_final_value) = true;
        *(s->is_blob_index) = true;

        return false;
      }
      case kTypeValue:
      case kTypeValuePreferredSeqno: {
        Slice v = GetLengthPrefixedSlice(entry.encoded_value);
        if (type == kTypeValuePreferredSeqno) {
          v = ParsePackedValueForValue(v);
        }

        ReadOnlyMemTable::HandleTypeValue(
            s->key->user_key(), v, s->inplace_update_support == false,
            s->do_merge, *(s->merge_in_progress), merge_context,
            s->merge_operator, s->clock, s->statistics, s->logger, s->status,
            s->value, s->columns, s->is_blob_index);
        *(s->found_final_value) = true;
        return false;
      }
      case kTypeWideColumnEntity: {
        Slice v = GetLengthPrefixedSlice(entry.encoded_value);

        *(s->status) = Status::OK();
        bool default_blob_index_returned = false;

        if (!s->do_merge) {
          // Preserve the value with the goal of returning it as part of
          // raw merge operands to the user

          *(s->status) = PushWideColumnEntityDefaultOperand(
              s->key->user_key(), v, merge_context,
              s->inplace_update_support == false /* operand_pinned */,
              s->blob_fetcher);
        } else if (*(s->merge_in_progress)) {
          assert(s->do_merge);

          if (s->value || s->columns) {
            *(s->status) = MergeWithWideColumnEntityBaseValue(
                s->key->user_key(), v, merge_operator, merge_context, s->logger,
                s->statistics, s->clock, s->value, s->columns, s->blob_fetcher);
          }
        } else if (s->value) {
          Slice value_of_default;
          bool is_blob_reference = false;
          *(s->status) = WideColumnSerialization::GetValueOfDefaultColumn(
              v, value_of_default, is_blob_reference);
          if (s->status->ok()) {
            if (!is_blob_reference) {
              s->value->assign(value_of_default.data(),
                               value_of_default.size());
            } else if (s->is_blob_index != nullptr) {
              // Caller requested the raw blob index (StackableDB BlobDB); hand
              // back the serialized BlobIndex bytes without resolving.
              s->value->assign(value_of_default.data(),
                               value_of_default.size());
              default_blob_index_returned = true;
            } else {
              // Base RocksDB read of a blob-backed default column without
              // is_blob_index requested: not supported here.
              *(s->status) = Status::NotSupported(
                  "Encountered blob-backed default column without "
                  "is_blob_index");
            }
          }
        } else if (s->columns) {
          // NOTE/TODO: copying all of the wide columns that are inlined in the
          // memtable. (Blob-indirect columns avoid the copy in
          // MaybeResolveMemtableBlobValue()). We could consider avoiding the
          // copy, perhaps conditional on size, by pinning the SuperVersion with
          // the result, but there's no precedent for that, even without wide
          // columns (plain memtable values are copied too).
          *(s->status) = s->columns->SetWideColumnValue(v);
        }

        *(s->found_final_value) = true;

        if (s->is_blob_index != nullptr) {
          *(s->is_blob_index) = default_blob_index_returned;
        }

        return false;
      }
      case kTypeDeletion:
      case kTypeDeletionWithTimestamp:
      case kTypeSingleDeletion:
      case kTypeRangeDeletion: {
        ReadOnlyMemTable::HandleTypeDeletion(
            s->key->user_key(), *(s->merge_in_progress), s->merge_context,
            s->merge_operator, s->clock, s->statistics, s->logger, s->status,
            s->value, s->columns);
        *(s->found_final_value) = true;
        return false;
      }
      case kTypeMerge: {
        Slice v = GetLengthPrefixedSlice(entry.encoded_value);
        *(s->merge_in_progress) = true;
        *(s->found_final_value) = ReadOnlyMemTable::HandleTypeMerge(
            s->key->user_key(), v, s->inplace_update_support == false,
            s->do_merge, merge_context, s->merge_operator, s->clock,
            s->statistics, s->logger, s->status, s->value, s->columns);
        return !*(s->found_final_value);
      }
      default: {
        std::string msg("Corrupted value not expected.");
        if (s->allow_data_in_errors) {
          msg.append("Unrecognized value type: " +
                     std::to_string(static_cast<int>(type)) + ". ");
          msg.append("User key: " + user_key_slice.ToString(/*hex=*/true) +
                     ". ");
          msg.append("seq: " + std::to_string(seq) + ".");
        }
        *(s->found_final_value) = true;
        *(s->status) = Status::Corruption(msg.c_str());
        return false;
      }
    }
  }

  // s->state could be Corrupt, merge or notfound
  return false;
}

bool MemTable::Get(const LookupKey& key, std::string* value,
                   PinnableWideColumns* columns, std::string* timestamp,
                   Status* s, MergeContext* merge_context,
                   SequenceNumber* max_covering_tombstone_seq,
                   SequenceNumber* seq, const ReadOptions& read_opts,
                   bool immutable_memtable, ReadCallback* callback,
                   bool* is_blob_index, bool do_merge,
                   const BlobFetcher* blob_fetcher) {
  // The sequence number is updated synchronously in version_set.h
  if (IsEmpty()) {
    // Avoiding recording stats for speed.
    return false;
  }

  PERF_TIMER_GUARD(get_from_memtable_time);

  // Metadata reads widen the lookup seq to detect newer range tombstones. The
  // regular masking iterator must stay at the user's snapshot seq so such
  // tombstones only set metadata and do not hide snapshot-visible values.
  const SequenceNumber lookup_seq = GetInternalKeySeqno(key.internal_key());
  const MetadataReadBounds* metadata_read_bounds =
      callback != nullptr ? callback->GetMetadataReadBounds() : nullptr;
  const SequenceNumber range_del_read_seq =
      metadata_read_bounds != nullptr ? metadata_read_bounds->read_snapshot_seq
                                      : lookup_seq;
  assert(range_del_read_seq <= lookup_seq);
  if (callback != nullptr && callback->NeedToTrackNewerVersions() &&
      !is_range_del_table_empty_.LoadRelaxed()) {
    std::unique_ptr<FragmentedRangeTombstoneIterator> latest_range_del_iter(
        NewRangeTombstoneIteratorInternal(read_opts, lookup_seq,
                                          immutable_memtable,
                                          false /* refresh_if_lagging */));
    const SequenceNumber covering_seq =
        latest_range_del_iter != nullptr
            ? latest_range_del_iter->MaxCoveringTombstoneSeqnum(key.user_key(),
                                                                callback)
            : 0;
    if (covering_seq != 0) {
      callback->MaybeRecordNewerVersion(covering_seq, kTypeRangeDeletion);
    }
  }
  std::unique_ptr<FragmentedRangeTombstoneIterator> range_del_iter(
      NewRangeTombstoneIterator(read_opts, range_del_read_seq,
                                immutable_memtable));
  if (range_del_iter != nullptr) {
    SequenceNumber covering_seq =
        range_del_iter->MaxCoveringTombstoneSeqnum(key.user_key());
    if (covering_seq > *max_covering_tombstone_seq) {
      *max_covering_tombstone_seq = covering_seq;
      if (timestamp) {
        // Will be overwritten in SaveValue() if there is a point key with
        // a higher seqno.
        timestamp->assign(range_del_iter->timestamp().data(),
                          range_del_iter->timestamp().size());
      }
    }
  }

  bool found_final_value = false;
  bool merge_in_progress = s->IsMergeInProgress();
  bool may_contain = true;
  Slice user_key_without_ts = StripTimestampFromUserKey(key.user_key(), ts_sz_);
  bool bloom_checked = false;
  if (bloom_filter_) {
    // when both memtable_whole_key_filtering and prefix_extractor_ are set,
    // only do whole key filtering for Get() to save CPU
    if (moptions_.memtable_whole_key_filtering) {
      may_contain = bloom_filter_->MayContain(user_key_without_ts);
      bloom_checked = true;
    } else {
      assert(prefix_extractor_);
      if (prefix_extractor_->InDomain(user_key_without_ts)) {
        may_contain = bloom_filter_->MayContain(
            prefix_extractor_->Transform(user_key_without_ts));
        bloom_checked = true;
      }
    }
  }

  if (bloom_filter_ && !may_contain) {
    // iter is null if prefix bloom says the key does not exist
    PERF_COUNTER_ADD(bloom_memtable_miss_count, 1);
    *seq = kMaxSequenceNumber;
  } else {
    if (bloom_checked) {
      PERF_COUNTER_ADD(bloom_memtable_hit_count, 1);
    }
    GetFromTable(key, *max_covering_tombstone_seq, do_merge, callback,
                 is_blob_index, value, columns, timestamp, s, merge_context,
                 seq, &found_final_value, &merge_in_progress, blob_fetcher);
  }

  // No change to value, since we have not yet found a Put/Delete
  // Propagate corruption error
  if (!found_final_value && merge_in_progress) {
    if (s->ok()) {
      *s = Status::MergeInProgress();
    } else {
      assert(s->IsMergeInProgress());
    }
  }
  PERF_COUNTER_ADD(get_from_memtable_count, 1);
  return found_final_value;
}

void MemTable::GetFromTable(
    const LookupKey& key, SequenceNumber max_covering_tombstone_seq,
    bool do_merge, ReadCallback* callback, bool* is_blob_index,
    std::string* value, PinnableWideColumns* columns, std::string* timestamp,
    Status* s, MergeContext* merge_context, SequenceNumber* seq,
    bool* found_final_value, bool* merge_in_progress,
    const BlobFetcher* blob_fetcher, bool* newer_version_present) {
  Saver saver;
  saver.status = s;
  saver.found_final_value = found_final_value;
  saver.merge_in_progress = merge_in_progress;
  saver.key = &key;
  saver.value = value;
  saver.columns = columns;
  saver.timestamp = timestamp;
  saver.seq = kMaxSequenceNumber;
  saver.mem = this;
  saver.merge_context = merge_context;
  saver.max_covering_tombstone_seq = max_covering_tombstone_seq;
  saver.merge_operator = moptions_.merge_operator;
  saver.logger = moptions_.info_log;
  saver.inplace_update_support = moptions_.inplace_update_support;
  saver.statistics = moptions_.statistics;
  saver.clock = clock_;
  saver.blob_fetcher = blob_fetcher;
  saver.callback_ = callback;
  saver.is_blob_index = is_blob_index;
  saver.do_merge = do_merge;
  saver.allow_data_in_errors = moptions_.allow_data_in_errors;
  saver.protection_bytes_per_key = moptions_.protection_bytes_per_key;
  saver.newer_version_present = newer_version_present;

  if (use_custom_key_storage_) {
    if (moptions_.paranoid_memory_checks ||
        moptions_.memtable_verify_per_key_checksum_on_seek) {
      Status check_s = table_->GetWithEntryViewAndValidate(
          key, &saver, SaveValue</*kUseCustomKeyStorage=*/true>,
          moptions_.allow_data_in_errors, moptions_.paranoid_memory_checks,
          entry_view_validation_callback_);
      // Any non-OK status fails the read, unlike the encoded-entry path,
      // which fails only on Corruption: the default returns NotSupported, and
      // checks the user asked for must not be skipped silently.
      if (!check_s.ok()) {
        *(saver.status) = check_s;
        // Should stop searching the LSM.
        *(saver.found_final_value) = true;
      }
    } else {
      table_->GetWithEntryView(key, &saver,
                               SaveValue</*kUseCustomKeyStorage=*/true>);
    }
  } else if (!moptions_.paranoid_memory_checks &&
             !moptions_.memtable_verify_per_key_checksum_on_seek) {
    table_->Get(key, &saver, SaveValue</*kUseCustomKeyStorage=*/false>);
  } else {
    Status check_s = table_->GetAndValidate(
        key, &saver, SaveValue</*kUseCustomKeyStorage=*/false>,
        moptions_.allow_data_in_errors, moptions_.paranoid_memory_checks,
        key_validation_callback_);
    if (check_s.IsCorruption()) {
      *(saver.status) = check_s;
      // Should stop searching the LSM.
      *(saver.found_final_value) = true;
    }
  }
  assert(s->ok() || s->IsMergeInProgress() || *found_final_value);
  *seq = saver.seq;
}

Status MemTable::ValidateKey(const char* key, bool allow_data_in_errors) {
  return VerifyEntryChecksum(key, moptions_.protection_bytes_per_key,
                             allow_data_in_errors);
}

Status MemTable::ValidateEntryView(const MemTableRep::EntryView& entry,
                                   bool allow_data_in_errors) {
  return VerifyEntryChecksum(entry, moptions_.protection_bytes_per_key,
                             allow_data_in_errors);
}

void MemTable::MultiGet(const ReadOptions& read_options, MultiGetRange* range,
                        ReadCallback* callback, bool immutable_memtable,
                        const BlobFetcher* blob_fetcher) {
  // The sequence number is updated synchronously in version_set.h
  if (IsEmpty()) {
    // Avoiding recording stats for speed.
    return;
  }
  PERF_TIMER_GUARD(get_from_memtable_time);

  MultiGetRange temp_range(*range, range->begin(), range->end());
  const bool has_range_del = !is_range_del_table_empty_.LoadRelaxed();
  const bool apply_range_del =
      has_range_del && !read_options.ignore_range_deletions;
  bool track_range_del_metadata = false;
  if (has_range_del && callback != nullptr &&
      callback->GetMetadataReadBounds() != nullptr) {
    for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
      if (callback->NeedToTrackNewerVersions(&iter->newer_version_present)) {
        track_range_del_metadata = true;
        break;
      }
    }
  }

  // For now, memtable Bloom filter is effectively disabled if there are range
  // tombstones that must affect either read results or metadata.
  // TODO: allow Bloom checks where max_covering_tombstone_seq==0.
  if (bloom_filter_ && !apply_range_del && !track_range_del_metadata) {
    bool whole_key =
        !prefix_extractor_ || moptions_.memtable_whole_key_filtering;
    std::array<Slice, MultiGetContext::MAX_BATCH_SIZE> bloom_keys;
    std::array<bool, MultiGetContext::MAX_BATCH_SIZE> may_match;
    std::array<size_t, MultiGetContext::MAX_BATCH_SIZE> range_indexes;
    int num_keys = 0;
    for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
      if (whole_key) {
        bloom_keys[num_keys] = iter->ukey_without_ts;
        range_indexes[num_keys++] = iter.index();
      } else if (prefix_extractor_->InDomain(iter->ukey_without_ts)) {
        bloom_keys[num_keys] =
            prefix_extractor_->Transform(iter->ukey_without_ts);
        range_indexes[num_keys++] = iter.index();
      }
    }
    bloom_filter_->MayContain(num_keys, bloom_keys.data(), may_match.data());
    for (int i = 0; i < num_keys; ++i) {
      if (!may_match[i]) {
        temp_range.SkipIndex(range_indexes[i]);
        PERF_COUNTER_ADD(bloom_memtable_miss_count, 1);
      } else {
        PERF_COUNTER_ADD(bloom_memtable_hit_count, 1);
      }
    }
  }

  // Use batch lookup optimization when enabled
  // The batched lookup reads encoded entries.
  bool use_batch_optimization =
      moptions_.memtable_batch_lookup_optimization && !use_custom_key_storage_;
  bool validate = moptions_.paranoid_memory_checks ||
                  moptions_.memtable_verify_per_key_checksum_on_seek;

  // For metadata-tracking reads, allocate one "latest" range tombstone
  // iterator per memtable batch (highest seq across the keys that requested
  // metadata that has not already observed newer data) instead of one per key.
  std::unique_ptr<FragmentedRangeTombstoneIterator> latest_range_del_iter;
  if (track_range_del_metadata) {
    SequenceNumber latest_range_del_read_seq = 0;
    for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
      if (callback->NeedToTrackNewerVersions(&iter->newer_version_present)) {
        latest_range_del_read_seq =
            std::max(latest_range_del_read_seq,
                     GetInternalKeySeqno(iter->lkey->internal_key()));
      }
    }
    if (latest_range_del_read_seq > 0) {
      latest_range_del_iter.reset(NewRangeTombstoneIteratorInternal(
          read_options, latest_range_del_read_seq, immutable_memtable,
          false /* refresh_if_lagging */));
    }
  }

  if (use_batch_optimization) {
    // Phase 1: Handle range tombstones and set up Savers for batched lookup
    std::array<Saver, MultiGetContext::MAX_BATCH_SIZE> savers{};
    std::array<const char*, MultiGetContext::MAX_BATCH_SIZE> memtable_keys{};
    std::array<void*, MultiGetContext::MAX_BATCH_SIZE> callback_args{};
    std::array<bool, MultiGetContext::MAX_BATCH_SIZE> found_final_values{};
    std::array<bool, MultiGetContext::MAX_BATCH_SIZE> merge_in_progresses{};
    size_t num_keys = 0;

    for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
      if (apply_range_del || latest_range_del_iter != nullptr) {
        if (latest_range_del_iter != nullptr &&
            callback->NeedToTrackNewerVersions(&iter->newer_version_present)) {
          const SequenceNumber covering_seq =
              latest_range_del_iter->MaxCoveringTombstoneSeqnum(
                  iter->lkey->user_key(), callback);
          if (covering_seq != 0) {
            callback->MaybeRecordNewerVersion(covering_seq, kTypeRangeDeletion,
                                              &iter->newer_version_present);
          }
        }
        if (apply_range_del) {
          const SequenceNumber lookup_seq =
              GetInternalKeySeqno(iter->lkey->internal_key());
          const MetadataReadBounds* metadata_read_bounds =
              callback != nullptr ? callback->GetMetadataReadBounds() : nullptr;
          const SequenceNumber range_del_read_seq =
              metadata_read_bounds != nullptr
                  ? metadata_read_bounds->read_snapshot_seq
                  : lookup_seq;
          assert(range_del_read_seq <= lookup_seq);
          std::unique_ptr<FragmentedRangeTombstoneIterator> range_del_iter(
              NewRangeTombstoneIteratorInternal(
                  read_options, range_del_read_seq, immutable_memtable,
                  false /* refresh_if_lagging */));
          SequenceNumber covering_seq =
              range_del_iter->MaxCoveringTombstoneSeqnum(
                  iter->lkey->user_key());
          if (covering_seq > iter->max_covering_tombstone_seq) {
            iter->max_covering_tombstone_seq = covering_seq;
            if (iter->timestamp) {
              iter->timestamp->assign(range_del_iter->timestamp().data(),
                                      range_del_iter->timestamp().size());
            }
          }
        }
      }

      found_final_values[num_keys] = false;
      merge_in_progresses[num_keys] = iter->s->IsMergeInProgress();
      Saver& saver = savers[num_keys];
      saver.status = iter->s;
      saver.found_final_value = &found_final_values[num_keys];
      saver.merge_in_progress = &merge_in_progresses[num_keys];
      saver.key = iter->lkey;
      saver.value = iter->value ? iter->value->GetSelf() : nullptr;
      saver.columns = iter->columns;
      saver.timestamp = iter->timestamp;
      saver.seq = kMaxSequenceNumber;
      saver.mem = this;
      saver.merge_context = &(iter->merge_context);
      saver.max_covering_tombstone_seq = iter->max_covering_tombstone_seq;
      saver.merge_operator = moptions_.merge_operator;
      saver.logger = moptions_.info_log;
      saver.inplace_update_support = moptions_.inplace_update_support;
      saver.statistics = moptions_.statistics;
      saver.clock = clock_;
      saver.blob_fetcher = blob_fetcher;
      saver.callback_ = callback;
      saver.is_blob_index = &iter->is_blob_index;
      saver.do_merge = true;
      saver.allow_data_in_errors = moptions_.allow_data_in_errors;
      saver.protection_bytes_per_key = moptions_.protection_bytes_per_key;
      saver.newer_version_present =
          callback != nullptr && callback->GetMetadataReadBounds() != nullptr
              ? &iter->newer_version_present
              : nullptr;

      memtable_keys[num_keys] = iter->lkey->memtable_key().data();
      callback_args[num_keys] = &savers[num_keys];
      num_keys++;
    }

    // Phase 2: Batched lookup
    if (num_keys > 0) {
      Status check_s =
          table_->MultiGet(num_keys, memtable_keys.data(), callback_args.data(),
                           SaveValue</*kUseCustomKeyStorage=*/false>,
                           moptions_.allow_data_in_errors,
                           validate ? moptions_.paranoid_memory_checks : false,
                           validate ? key_validation_callback_ : nullptr);
      if (check_s.IsCorruption()) {
        // Mark all remaining keys as corruption
        for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
          *(iter->s) = check_s;
          range->MarkKeyDone(iter);
        }
        return;
      }
    }

    // Phase 3: Process results
    size_t result_idx = 0;
    for (auto iter = temp_range.begin(); iter != temp_range.end();
         ++iter, ++result_idx) {
      bool found_final_value = found_final_values[result_idx];
      bool merge_in_progress = merge_in_progresses[result_idx];

      if (!found_final_value && merge_in_progress) {
        if (iter->s->ok()) {
          *(iter->s) = Status::MergeInProgress();
        } else {
          assert(iter->s->IsMergeInProgress());
        }
      }

      if (found_final_value ||
          (!iter->s->ok() && !iter->s->IsMergeInProgress())) {
        assert(found_final_value);
        if (iter->value) {
          iter->value->PinSelf();
          range->AddValueSize(iter->value->size());
        } else {
          assert(iter->columns);
          range->AddValueSize(iter->columns->payload_size());
        }

        range->MarkKeyDone(iter);
        RecordTick(moptions_.statistics, MEMTABLE_HIT);
        if (range->GetValueSize() > read_options.value_size_soft_limit) {
          for (auto range_iter = range->begin(); range_iter != range->end();
               ++range_iter) {
            range->MarkKeyDone(range_iter);
            *(range_iter->s) = Status::Aborted();
          }
          break;
        }
      }
    }
  } else {
    // Per-key lookup path
    for (auto iter = temp_range.begin(); iter != temp_range.end(); ++iter) {
      bool found_final_value{false};
      bool merge_in_progress = iter->s->IsMergeInProgress();
      if (apply_range_del || latest_range_del_iter != nullptr) {
        if (latest_range_del_iter != nullptr &&
            callback->NeedToTrackNewerVersions(&iter->newer_version_present)) {
          const SequenceNumber covering_seq =
              latest_range_del_iter->MaxCoveringTombstoneSeqnum(
                  iter->lkey->user_key(), callback);
          if (covering_seq != 0) {
            callback->MaybeRecordNewerVersion(covering_seq, kTypeRangeDeletion,
                                              &iter->newer_version_present);
          }
        }
        if (apply_range_del) {
          const SequenceNumber lookup_seq =
              GetInternalKeySeqno(iter->lkey->internal_key());
          const MetadataReadBounds* metadata_read_bounds =
              callback != nullptr ? callback->GetMetadataReadBounds() : nullptr;
          const SequenceNumber range_del_read_seq =
              metadata_read_bounds != nullptr
                  ? metadata_read_bounds->read_snapshot_seq
                  : lookup_seq;
          assert(range_del_read_seq <= lookup_seq);
          std::unique_ptr<FragmentedRangeTombstoneIterator> range_del_iter(
              NewRangeTombstoneIteratorInternal(
                  read_options, range_del_read_seq, immutable_memtable,
                  false /* refresh_if_lagging */));
          SequenceNumber covering_seq =
              range_del_iter->MaxCoveringTombstoneSeqnum(
                  iter->lkey->user_key());
          if (covering_seq > iter->max_covering_tombstone_seq) {
            iter->max_covering_tombstone_seq = covering_seq;
            if (iter->timestamp) {
              iter->timestamp->assign(range_del_iter->timestamp().data(),
                                      range_del_iter->timestamp().size());
            }
          }
        }
      }
      SequenceNumber dummy_seq;
      GetFromTable(
          *(iter->lkey), iter->max_covering_tombstone_seq, true, callback,
          &iter->is_blob_index, iter->value ? iter->value->GetSelf() : nullptr,
          iter->columns, iter->timestamp, iter->s, &(iter->merge_context),
          &dummy_seq, &found_final_value, &merge_in_progress, blob_fetcher,
          callback != nullptr && callback->GetMetadataReadBounds() != nullptr
              ? &iter->newer_version_present
              : nullptr);

      if (!found_final_value && merge_in_progress) {
        if (iter->s->ok()) {
          *(iter->s) = Status::MergeInProgress();
        } else {
          assert(iter->s->IsMergeInProgress());
        }
      }

      if (found_final_value ||
          (!iter->s->ok() && !iter->s->IsMergeInProgress())) {
        assert(found_final_value);
        if (iter->value) {
          iter->value->PinSelf();
          range->AddValueSize(iter->value->size());
        } else {
          assert(iter->columns);
          range->AddValueSize(iter->columns->payload_size());
        }

        range->MarkKeyDone(iter);
        RecordTick(moptions_.statistics, MEMTABLE_HIT);
        if (range->GetValueSize() > read_options.value_size_soft_limit) {
          for (auto range_iter = range->begin(); range_iter != range->end();
               ++range_iter) {
            range->MarkKeyDone(range_iter);
            *(range_iter->s) = Status::Aborted();
          }
          break;
        }
      }
    }
  }
  PERF_COUNTER_ADD(get_from_memtable_count, 1);
}

Status MemTable::Update(SequenceNumber seq, ValueType value_type,
                        const Slice& key, const Slice& value,
                        const ProtectionInfoKVOS64* kv_prot_info) {
  LookupKey lkey(key, seq);
  Slice mem_key = lkey.memtable_key();

  std::unique_ptr<MemTableRep::Iterator> iter(
      table_->GetDynamicPrefixIterator());
  iter->Seek(lkey.internal_key(), mem_key.data());

  if (iter->Valid()) {
    // Refer to comments under MemTable::Add() for entry format. The entry is
    // read as an EntryView, which also serves a rep with custom key storage;
    // only its encoded value is rewritten, in the rep's buffer.
    // Check that it belongs to same user key.  We do not check the
    // sequence number since the Seek() call above should have skipped
    // all entries with overly large sequence numbers.
    const MemTableRep::EntryView entry = iter->entry_view();
    if (comparator_.comparator.user_comparator()->Equal(
            ExtractUserKey(entry.internal_key), lkey.user_key())) {
      // Correct user key
      const uint64_t tag = ExtractInternalKeyFooter(entry.internal_key);
      ValueType type;
      SequenceNumber existing_seq;
      UnPackSequenceAndType(tag, &existing_seq, &type);
      assert(existing_seq != seq);
      if (type == value_type) {
        char* encoded_value = const_cast<char*>(entry.encoded_value);
        Slice prev_value = GetLengthPrefixedSlice(encoded_value);
        uint32_t prev_size = static_cast<uint32_t>(prev_value.size());
        uint32_t new_size = static_cast<uint32_t>(value.size());

        // Update the value in place if the new value fits and no range
        // tombstone in this memtable deletes the previous value. The updated
        // entry keeps its sequence number, so a deleted entry would stay
        // deleted.
        if (new_size <= prev_size &&
            !IsDeletedByRangeTombstone(lkey.user_key(), existing_seq, seq)) {
          WriteLock wl(GetLock(lkey.user_key()));
          char* p = EncodeVarint32(encoded_value, new_size);
          memcpy(p, value.data(), value.size());
          RecordTick(moptions_.statistics, NUMBER_KEYS_UPDATED);
          if (kv_prot_info != nullptr) {
            ProtectionInfoKVOS64 updated_kv_prot_info(*kv_prot_info);
            // `seq` is swallowed and `existing_seq` prevails.
            updated_kv_prot_info.UpdateS(seq, existing_seq);
            UpdateEntryChecksum(&updated_kv_prot_info, key, value, type,
                                existing_seq, p + value.size());
            return VerifyUpdatedEntry(*iter, entry.internal_key,
                                      Slice(p, value.size()),
                                      updated_kv_prot_info);
          } else {
            UpdateEntryChecksum(nullptr, key, value, type, existing_seq,
                                p + value.size());
          }
          return Status::OK();
        }
      }
    }
  }

  // The latest value is not value_type or key doesn't exist
  return Add(seq, value_type, key, value, kv_prot_info);
}

Status MemTable::UpdateCallback(SequenceNumber seq, const Slice& key,
                                const Slice& delta,
                                const ProtectionInfoKVOS64* kv_prot_info) {
  LookupKey lkey(key, seq);
  Slice memkey = lkey.memtable_key();

  std::unique_ptr<MemTableRep::Iterator> iter(
      table_->GetDynamicPrefixIterator());
  iter->Seek(lkey.internal_key(), memkey.data());

  if (iter->Valid()) {
    // Refer to comments under MemTable::Add() for entry format, and to
    // Update() for how the entry is read.
    // Check that it belongs to same user key.  We do not check the
    // sequence number since the Seek() call above should have skipped
    // all entries with overly large sequence numbers.
    const MemTableRep::EntryView entry = iter->entry_view();
    if (comparator_.comparator.user_comparator()->Equal(
            ExtractUserKey(entry.internal_key), lkey.user_key())) {
      // Correct user key
      const uint64_t tag = ExtractInternalKeyFooter(entry.internal_key);
      ValueType type;
      uint64_t existing_seq;
      UnPackSequenceAndType(tag, &existing_seq, &type);
      // A value that a range tombstone in this memtable deletes is treated as
      // missing. On a live write, the caller then reads the existing value
      // through the DB.
      if (type == kTypeValue &&
          !IsDeletedByRangeTombstone(lkey.user_key(), existing_seq, seq)) {
        char* encoded_value = const_cast<char*>(entry.encoded_value);
        Slice prev_value = GetLengthPrefixedSlice(encoded_value);
        uint32_t prev_size = static_cast<uint32_t>(prev_value.size());

        char* prev_buffer = const_cast<char*>(prev_value.data());
        uint32_t new_prev_size = prev_size;

        std::string str_value;
        WriteLock wl(GetLock(lkey.user_key()));
        auto status = moptions_.inplace_callback(prev_buffer, &new_prev_size,
                                                 delta, &str_value);
        if (status == UpdateStatus::UPDATED_INPLACE) {
          // Value already updated by callback.
          assert(new_prev_size <= prev_size);
          if (new_prev_size < prev_size) {
            // overwrite the new prev_size
            char* p = EncodeVarint32(encoded_value, new_prev_size);
            if (VarintLength(new_prev_size) < VarintLength(prev_size)) {
              // shift the value buffer as well.
              memcpy(p, prev_buffer, new_prev_size);
              prev_buffer = p;
            }
          }
          RecordTick(moptions_.statistics, NUMBER_KEYS_UPDATED);
          UpdateFlushState();
          Slice new_value(prev_buffer, new_prev_size);
          if (kv_prot_info != nullptr) {
            ProtectionInfoKVOS64 updated_kv_prot_info(*kv_prot_info);
            // `seq` is swallowed and `existing_seq` prevails.
            updated_kv_prot_info.UpdateS(seq, existing_seq);
            updated_kv_prot_info.UpdateV(delta, new_value);
            UpdateEntryChecksum(&updated_kv_prot_info, key, new_value, type,
                                existing_seq, prev_buffer + new_prev_size);
            return VerifyUpdatedEntry(*iter, entry.internal_key, new_value,
                                      updated_kv_prot_info);
          } else {
            UpdateEntryChecksum(nullptr, key, new_value, type, existing_seq,
                                prev_buffer + new_prev_size);
          }
          return Status::OK();
        } else if (status == UpdateStatus::UPDATED) {
          Status s;
          if (kv_prot_info != nullptr) {
            ProtectionInfoKVOS64 updated_kv_prot_info(*kv_prot_info);
            updated_kv_prot_info.UpdateV(delta, str_value);
            s = Add(seq, kTypeValue, key, Slice(str_value),
                    &updated_kv_prot_info);
          } else {
            s = Add(seq, kTypeValue, key, Slice(str_value),
                    nullptr /* kv_prot_info */);
          }
          RecordTick(moptions_.statistics, NUMBER_KEYS_WRITTEN);
          UpdateFlushState();
          return s;
        } else if (status == UpdateStatus::UPDATE_FAILED) {
          // `UPDATE_FAILED` is named incorrectly. It indicates no update
          // happened. It does not indicate a failure happened.
          UpdateFlushState();
          return Status::OK();
        }
      }
    }
  }
  // The latest value is not `kTypeValue` or key doesn't exist
  return Status::NotFound();
}

size_t MemTable::CountSuccessiveMergeEntries(const LookupKey& key,
                                             size_t limit) {
  Slice memkey = key.memtable_key();

  // A total ordered iterator is costly for some memtablerep (prefix aware
  // reps). By passing in the user key, we allow efficient iterator creation.
  // The iterator only needs to be ordered within the same user key.
  std::unique_ptr<MemTableRep::Iterator> iter(
      table_->GetDynamicPrefixIterator());
  iter->Seek(key.internal_key(), memkey.data());

  size_t num_successive_merges = 0;

  for (; iter->Valid() && num_successive_merges < limit; iter->Next()) {
    // Other reps decode key() directly; going through entry_view() would add a
    // second virtual call per entry on their path.
    const Slice internal_key = use_custom_key_storage_
                                   ? iter->entry_view().internal_key
                                   : GetLengthPrefixedSlice(iter->key());
    if (!comparator_.comparator.user_comparator()->Equal(
            ExtractUserKey(internal_key), key.user_key())) {
      break;
    }

    const uint64_t tag = ExtractInternalKeyFooter(internal_key);
    ValueType type;
    uint64_t unused;
    UnPackSequenceAndType(tag, &unused, &type);
    if (type != kTypeMerge) {
      break;
    }

    ++num_successive_merges;
  }

  return num_successive_merges;
}

void MemTableRep::Get(const LookupKey& k, void* callback_args,
                      bool (*callback_func)(void* arg, const char* entry)) {
  auto iter = GetDynamicPrefixIterator();
  for (iter->Seek(k.internal_key(), k.memtable_key().data());
       iter->Valid() && callback_func(callback_args, iter->key());
       iter->Next()) {
  }
}

MemTableRep::EntryView MemTableRep::Iterator::entry_view() const {
  const Slice internal_key = GetLengthPrefixedSlice(key());
  return {internal_key, internal_key.data() + internal_key.size()};
}

void MemTableRep::GetWithEntryView(
    const LookupKey& k, void* callback_args,
    bool (*callback_func)(void* arg, const EntryView& entry)) {
  // Like the default Get(), use the prefix iterator: a prefix-aware rep can
  // then avoid building a total order over the whole memtable per lookup.
  std::unique_ptr<Iterator> iter(GetDynamicPrefixIterator());
  for (iter->Seek(k.internal_key(), k.memtable_key().data());
       iter->Valid() && callback_func(callback_args, iter->entry_view());
       iter->Next()) {
  }
}

Status MemTableRep::MultiGet(
    size_t num_keys, const char* const* keys, void** callback_args,
    bool (*callback_func)(void* arg, const char* entry),
    bool allow_data_in_errors, bool detect_key_out_of_order,
    const std::function<Status(const char*, bool)>& key_validation_callback) {
  bool validate = detect_key_out_of_order || key_validation_callback != nullptr;
  std::unique_ptr<Iterator> iter(GetIterator());
  for (size_t i = 0; i < num_keys; ++i) {
    Slice dummy;
    if (validate) {
      Status s = iter->SeekAndValidate(dummy, keys[i], allow_data_in_errors,
                                       detect_key_out_of_order,
                                       key_validation_callback);
      for (; iter->Valid() && s.ok() &&
             callback_func(callback_args[i], iter->key());
           s = iter->NextAndValidate(allow_data_in_errors)) {
      }
      if (!s.ok()) {
        return s;
      }
    } else {
      iter->Seek(dummy, keys[i]);
      for (; iter->Valid() && callback_func(callback_args[i], iter->key());
           iter->Next()) {
      }
    }
  }
  return Status::OK();
}

void MemTable::RefLogContainingPrepSection(uint64_t log) {
  assert(log > 0);
  auto cur = min_prep_log_referenced_.load();
  while ((log < cur || cur == 0) &&
         !min_prep_log_referenced_.compare_exchange_strong(cur, log)) {
    cur = min_prep_log_referenced_.load();
  }
}

uint64_t MemTable::GetMinLogContainingPrepSection() {
  return min_prep_log_referenced_.load();
}

void MemTable::MaybeUpdateNewestUDT(const char* udt_data) {
  assert(ts_sz_ > 0);
  const Comparator* ucmp = GetInternalKeyComparator().user_comparator();
  const Slice udt(udt_data, ts_sz_);
  const char* cur = newest_udt_data_.Load();
  while (cur == nullptr ||
         ucmp->CompareTimestamp(udt, Slice(cur, ts_sz_)) > 0) {
    if (newest_udt_data_.CasWeak(cur, udt.data())) {
      break;
    }
  }
}

Slice MemTable::GetNewestUDT() const {
  assert(ts_sz_ > 0);
  const char* data = newest_udt_data_.Load();
  if (data == nullptr) {
    return Slice();
  }
  return Slice(data, ts_sz_);
}

}  // namespace ROCKSDB_NAMESPACE
