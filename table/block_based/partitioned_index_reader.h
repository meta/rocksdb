//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "file/file_prefetch_buffer.h"
#include "port/likely.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "table/block_based/block.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/block_based/cachable_entry.h"
#include "table/block_based/index_reader_common.h"
#include "trace_replay/block_cache_tracer.h"
#include "util/cast_util.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {
// Overview of the decoded top-level partition arrays (`top_index_entries_` /
// `top_index_keys_` in PartitionIndexReader, and `top_filter_entries_` /
// `top_filter_keys_` in PartitionedFilterBlockReader):
// - Background: a partitioned index or filter has a small top-level block with
//   one separator key and one BlockHandle per partition. When the table reader
//   holds that top-level block for the life of the table
//   (`cache_index_and_filter_blocks=false` or top-level pinning enabled), the
//   constructor decodes it once into a flat entry array whose separator key
//   bytes live in a single contiguous string buffer. Lookups binary-search the
//   array instead of decoding the top-level block on every operation.
// - Pinning: when partition pinning is enabled, `CacheDependencies()` replaces
//   handles with pinned block pointers at table open. PartitionIndexReader does
//   so only when all partitions are pinned (`all_partitions_pinned_`);
//   PartitionedFilterBlockReader does so per partition that has a non-null
//   FilterBitsReader (`is_pinned`).
// - Callers: `Get()` and `MultiGet()` use `top_index_entries_` via
//   `TryNewFastGetIterator()` unless a custom user-defined index reader is
//   installed. `NewIterator()` uses it only when all partitions are pinned.
//   `PartitionedFilterBlockReader::MayMatch()` uses `top_filter_entries_`
//   whenever non-empty.
// - Fallback (old path): the arrays remain empty, and the existing code runs,
//   when the top-level block is not held by the reader, when the comparator
//   uses user-defined timestamps (`timestamp_size() != 0`), when decoding
//   fails, or when total decoded separator key bytes exceed 4 GiB.

// Appends decoded separator key `k` to `keys` and records its `(offset, size)`
// as `uint32_t`. Returns false without modifying `keys` if the total decoded
// key bytes would exceed `uint32_t::max()` (4 GiB) -- decoded keys can exceed
// the encoded top-level block size under `index_block_restart_interval > 1` or
// format_version 8 common-prefix compression.
inline bool AppendTopPartitionKey(std::string* keys, const Slice& k,
                                  uint32_t* key_offset, uint32_t* key_size) {
  if (UNLIKELY(k.size() > std::numeric_limits<uint32_t>::max() ||
               keys->size() >
                   std::numeric_limits<uint32_t>::max() - k.size())) {
    return false;
  }
  *key_offset = static_cast<uint32_t>(keys->size());
  *key_size = static_cast<uint32_t>(k.size());
  keys->append(k.data(), k.size());
  return true;
}

// Returns the index of the first entry in `entries` whose separator key in
// `keys` is >= `target` (`std::lower_bound`), or `entries.size()` if none.
// Compares internal keys when `key_includes_seq` is true, else user keys.
// `FastPartitionIndexGetIter::Seek()` treats `entries.size()` as not found;
// `PartitionedFilterBlockReader` clamps it to the last partition.
template <typename Entry>
inline size_t FindTopPartitionEntry(const std::vector<Entry>& entries,
                                    const std::string& keys,
                                    const InternalKeyComparator& icomp,
                                    bool key_includes_seq,
                                    const Slice& target) {
  if (key_includes_seq) {
    typename std::vector<Entry>::const_iterator it = std::lower_bound(
        entries.begin(), entries.end(), target,
        [&keys, &icomp](const Entry& e, const Slice& t) {
          return icomp.Compare(Slice(keys.data() + e.key_offset, e.key_size),
                               t) < 0;
        });
    return lossless_cast<size_t>(it - entries.begin());
  }
  const Comparator* ucmp = icomp.user_comparator();
  const Slice target_uk = ExtractUserKey(target);
  typename std::vector<Entry>::const_iterator it = std::lower_bound(
      entries.begin(), entries.end(), target_uk,
      [&keys, ucmp](const Entry& e, const Slice& t) {
        return ucmp->Compare(Slice(keys.data() + e.key_offset, e.key_size), t) <
               0;
      });
  return lossless_cast<size_t>(it - entries.begin());
}
// Partitioned-index iterator backed by a pre-decoded top-level partition table
// (`entries` + contiguous `keys` buffer).
// Contract:
// - Supports Seek, Next, Prev, SeekToFirst, and SeekToLast.
// - SeekForPrev and SetPinnedItersMgr are not supported (no current caller
//   invokes them on two-level index iterators).
// - When `all_partitions_pinned` is false, `read_options` must be non-null and
//   outlive the iterator.
class FastPartitionIndexGetIter : public InternalIteratorBase<IndexValue> {
 public:
  // Compact top-level partition entry. Separator key bytes live in the parent
  // reader's single contiguous `top_index_keys_` buffer at
  // [key_offset, key_offset + key_size). When `all_partitions_pinned` is true,
  // `payload.pinned_block` is active; otherwise `payload.handle` is active.
  struct TopIndexEntry {
    union Payload {
      BlockHandle handle;
      Block* pinned_block;

      Payload() : handle(BlockHandle::NullBlockHandle()) {}
    };
    Payload payload;
    uint32_t key_offset = 0;
    uint32_t key_size = 0;
  };

  FastPartitionIndexGetIter(const BlockBasedTable* table,
                            const ReadOptions* read_options,
                            GetContext* get_context,
                            BlockCacheLookupContext* lookup_context,
                            const std::vector<TopIndexEntry>* entries,
                            const std::string* keys, bool all_partitions_pinned,
                            bool key_includes_seq, IndexBlockIter* block_iter)
      : table_(table),
        read_options_(read_options),
        get_context_(get_context),
        lookup_context_(lookup_context),
        entries_(entries),
        keys_(keys),
        all_partitions_pinned_(all_partitions_pinned),
        key_includes_seq_(key_includes_seq),
        block_iter_(block_iter) {}

  FastPartitionIndexGetIter(const FastPartitionIndexGetIter&) = delete;
  FastPartitionIndexGetIter& operator=(const FastPartitionIndexGetIter&) =
      delete;
  FastPartitionIndexGetIter(FastPartitionIndexGetIter&&) = delete;
  FastPartitionIndexGetIter& operator=(FastPartitionIndexGetIter&&) = delete;

  ~FastPartitionIndexGetIter() override {
    status_.PermitUncheckedError();
    if (block_iter_ != nullptr) {
      block_iter_->status().PermitUncheckedError();
    }
  }

  void Seek(const Slice& target) override;
  void Next() override;
  void Prev() override;
  void SeekToFirst() override;
  void SeekToLast() override;
  void SeekForPrev(const Slice&) override {
    valid_ = false;
    status_ = Status::InvalidArgument("SeekForPrev not supported");
    assert(false);
  }
  bool Valid() const override { return valid_ && block_iter_->Valid(); }
  Slice key() const override { return block_iter_->key(); }
  Slice user_key() const override { return block_iter_->user_key(); }
  IndexValue value() const override { return block_iter_->value(); }
  Status status() const override {
    if (!status_.ok()) {
      return status_;
    }
    return valid_ ? block_iter_->status() : Status::OK();
  }
  void SetPinnedItersMgr(PinnedIteratorsManager*) override { assert(false); }
  bool IsKeyPinned() const override { return false; }
  bool IsValuePinned() const override { return false; }

 protected:
  void SetBlockIter(IndexBlockIter* block_iter) { block_iter_ = block_iter; }

 private:
  void LoadPartition(size_t idx);
  void SkipEmptyForward();
  void SkipEmptyBackward();

  const BlockBasedTable* table_;
  const ReadOptions* read_options_;
  GetContext* get_context_;
  BlockCacheLookupContext* lookup_context_;
  const std::vector<TopIndexEntry>* entries_;
  const std::string* keys_;
  bool all_partitions_pinned_;
  bool key_includes_seq_;
  IndexBlockIter* block_iter_;
  size_t part_idx_ = 0;
  size_t loaded_part_idx_ = std::numeric_limits<size_t>::max();
  bool valid_ = false;
  Status status_;
};

// Index that allows binary search lookup in a two-level index structure.
class PartitionIndexReader : public BlockBasedTable::IndexReaderCommon {
 public:
  using TopIndexEntry = FastPartitionIndexGetIter::TopIndexEntry;

  // Read the partition index from the file and create an instance for
  // `PartitionIndexReader`.
  // On success, index_reader will be populated; otherwise it will remain
  // unmodified.
  static Status Create(const BlockBasedTable* table, const ReadOptions& ro,
                       FilePrefetchBuffer* prefetch_buffer, bool use_cache,
                       bool prefetch, bool pin,
                       BlockCacheLookupContext* lookup_context,
                       std::unique_ptr<IndexReader>* index_reader);

  // Returns an index iterator. When all partitions are pinned, iterates over
  // the decoded top-level array (or the single pinned partition directly).
  // Otherwise returns a PartitionedIndexIterator over the top-level index.
  InternalIteratorBase<IndexValue>* NewIterator(
      const ReadOptions& read_options, bool /* disable_prefix_seek */,
      IndexBlockIter* iter, GetContext* get_context,
      BlockCacheLookupContext* lookup_context) override;

  // Emplaces a stack-allocated FastPartitionIndexGetIter (or initializes
  // `iiter_on_stack` directly for a single all-pinned partition) when
  // `top_index_entries_` is populated; returns nullptr to fall back to
  // `NewIterator()`.
  InternalIteratorBase<IndexValue>* TryNewFastGetIterator(
      const ReadOptions& read_options, IndexBlockIter* iiter_on_stack,
      std::optional<FastPartitionIndexGetIter>* fast_iter_slot,
      GetContext* get_context, BlockCacheLookupContext* lookup_context) const;

  // Test-only inspection helpers for the decoded top-level array state.
  size_t TEST_NumTopIndexPartitions() const {
    return top_index_entries_.size();
  }
  bool TEST_AllPartitionsPinned() const { return all_partitions_pinned_; }
  bool TEST_IndexKeyIncludesSeq() const { return index_key_includes_seq(); }
  size_t TEST_NumUniformPinnedPartitions() const {
    if (!all_partitions_pinned_) {
      return 0;
    }
    size_t uniform_cnt = 0;
    for (const TopIndexEntry& entry : top_index_entries_) {
      if (entry.payload.pinned_block != nullptr &&
          entry.payload.pinned_block->IsUniform()) {
        ++uniform_cnt;
      }
    }
    return uniform_cnt;
  }

  Status CacheDependencies(const ReadOptions& ro, bool pin,
                           FilePrefetchBuffer* tail_prefetch_buffer) override;
  size_t ApproximateMemoryUsage() const override {
    size_t usage = ApproximateIndexBlockMemoryUsage();
#ifdef ROCKSDB_MALLOC_USABLE_SIZE
    usage += malloc_usable_size(const_cast<PartitionIndexReader*>(this));
#else
    usage += sizeof(*this);
#endif  // ROCKSDB_MALLOC_USABLE_SIZE
    usage += top_index_entries_.capacity() * sizeof(TopIndexEntry);
    usage += top_index_keys_.capacity();
    // TODO(myabandeh): more accurate estimate of partition_map_ mem usage
    return usage;
  }
  void EraseFromCacheBeforeDestruction(
      uint32_t /*uncache_aggressiveness*/) override;

 private:
  PartitionIndexReader(const BlockBasedTable* t,
                       CachableEntry<Block>&& index_block);
  void InitTopIndexEntries();

  // See the overview comment above `AppendTopPartitionKey()` in this header.
  std::vector<TopIndexEntry> top_index_entries_;
  std::string top_index_keys_;
  // True once CacheDependencies() has pinned every partition and replaced each
  // `top_index_entries_[i].payload` with its `Block* pinned_block`.
  bool all_partitions_pinned_ = false;
  // For partition blocks pinned in cache. This is expected to be "all or
  // none" so that !partition_map_.empty() can use an iterator expecting
  // all partitions to be saved here.
  UnorderedMap<uint64_t, CachableEntry<Block>> partition_map_;
};
}  // namespace ROCKSDB_NAMESPACE
