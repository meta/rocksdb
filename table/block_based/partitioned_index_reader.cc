//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include "table/block_based/partitioned_index_reader.h"

#include <cassert>
#include <functional>

#include "db/dbformat.h"
#include "file/random_access_file_reader.h"
#include "rocksdb/cache.h"
#include "rocksdb/file_system.h"
#include "rocksdb/io_status.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/table_reader_caller.h"
#include "table/block_based/block_based_table_reader.h"
#include "table/block_based/block_cache.h"
#include "table/block_based/block_type.h"
#include "table/block_based/partitioned_index_iterator.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "table/two_level_iterator.h"

namespace ROCKSDB_NAMESPACE {
namespace {
// Heap-allocated variant for PartitionIndexReader::NewIterator() over pinned
// partitions that owns its IndexBlockIter.
class OwnedFastPartitionIndexGetIter final : public FastPartitionIndexGetIter {
 public:
  OwnedFastPartitionIndexGetIter(const BlockBasedTable* table,
                                 const std::vector<TopIndexEntry>* entries,
                                 const std::string* keys, bool key_includes_seq)
      : FastPartitionIndexGetIter(table, nullptr, nullptr, nullptr, entries,
                                  keys, /*all_partitions_pinned=*/true,
                                  key_includes_seq, nullptr) {
    SetBlockIter(&owned_block_iter_);
  }

  OwnedFastPartitionIndexGetIter(const OwnedFastPartitionIndexGetIter&) =
      delete;
  OwnedFastPartitionIndexGetIter& operator=(
      const OwnedFastPartitionIndexGetIter&) = delete;
  OwnedFastPartitionIndexGetIter(OwnedFastPartitionIndexGetIter&&) = delete;
  OwnedFastPartitionIndexGetIter& operator=(OwnedFastPartitionIndexGetIter&&) =
      delete;

  ~OwnedFastPartitionIndexGetIter() override {
    // Clear base pointer before owned_block_iter_ is destroyed.
    owned_block_iter_.status().PermitUncheckedError();
    SetBlockIter(nullptr);
  }

 private:
  IndexBlockIter owned_block_iter_;
};
}  // namespace

void FastPartitionIndexGetIter::LoadPartition(size_t idx) {
  if (loaded_part_idx_ == idx && valid_) {
    return;
  }
  block_iter_->Invalidate(Status::OK());
  const auto* rep = table_->get_rep();
  const TopIndexEntry& entry = (*entries_)[idx];
  if (all_partitions_pinned_) {
    assert(entry.payload.pinned_block != nullptr);
    BlockBasedTable::InitBlockIterator<IndexBlockIter>(
        rep, entry.payload.pinned_block, BlockType::kIndex, block_iter_,
        /*block_contents_pinned=*/false);
    loaded_part_idx_ = idx;
    valid_ = true;
    return;
  }
  assert(read_options_ != nullptr);
  Status s;
  table_->NewDataBlockIterator<IndexBlockIter>(
      *read_options_, entry.payload.handle, block_iter_, BlockType::kIndex,
      get_context_, lookup_context_, /*prefetch_buffer=*/nullptr,
      /*for_compaction=*/false, /*async_read=*/false, s,
      /*use_block_cache_for_lookup=*/true);
  // NewDataBlockIterator() checks `s` on every path and overwrites it with the
  // placeholder-cache insert status on fill_cache=false reads even when the
  // block loaded cleanly into block_iter_. Decide failure from
  // block_iter_->status() instead.
  Status iter_status = block_iter_->status();
  if (!iter_status.ok()) {
    status_ = iter_status;
    block_iter_->Invalidate(Status::OK());
    loaded_part_idx_ = std::numeric_limits<size_t>::max();
    valid_ = false;
    return;
  }
  loaded_part_idx_ = idx;
  valid_ = true;
}

void FastPartitionIndexGetIter::SkipEmptyForward() {
  while (valid_ && !block_iter_->Valid() && block_iter_->status().ok()) {
    if (++part_idx_ >= entries_->size()) {
      valid_ = false;
      return;
    }
    LoadPartition(part_idx_);
    if (!valid_) {
      return;
    }
    block_iter_->SeekToFirst();
  }
}

void FastPartitionIndexGetIter::SkipEmptyBackward() {
  while (valid_ && !block_iter_->Valid() && block_iter_->status().ok()) {
    if (part_idx_ == 0) {
      valid_ = false;
      return;
    }
    --part_idx_;
    LoadPartition(part_idx_);
    if (!valid_) {
      return;
    }
    block_iter_->SeekToLast();
  }
}

void FastPartitionIndexGetIter::Seek(const Slice& target) {
  status_ = Status::OK();
  if (entries_->empty()) {
    valid_ = false;
    return;
  }
  const size_t idx = FindTopPartitionEntry(
      *entries_, *keys_, table_->get_rep()->internal_comparator,
      key_includes_seq_, target);
  if (idx >= entries_->size()) {
    valid_ = false;
    return;
  }
  part_idx_ = idx;
  LoadPartition(part_idx_);
  if (!valid_) {
    return;
  }
  block_iter_->Seek(target);
  SkipEmptyForward();
}

void FastPartitionIndexGetIter::SeekToFirst() {
  status_ = Status::OK();
  if (entries_->empty()) {
    valid_ = false;
    return;
  }
  part_idx_ = 0;
  LoadPartition(part_idx_);
  if (valid_) {
    block_iter_->SeekToFirst();
    SkipEmptyForward();
  }
}

void FastPartitionIndexGetIter::SeekToLast() {
  status_ = Status::OK();
  if (entries_->empty()) {
    valid_ = false;
    return;
  }
  part_idx_ = entries_->size() - 1;
  LoadPartition(part_idx_);
  if (valid_) {
    block_iter_->SeekToLast();
    SkipEmptyBackward();
  }
}

void FastPartitionIndexGetIter::Next() {
  assert(valid_);
  block_iter_->Next();
  SkipEmptyForward();
}

void FastPartitionIndexGetIter::Prev() {
  assert(valid_);
  block_iter_->Prev();
  SkipEmptyBackward();
}

PartitionIndexReader::PartitionIndexReader(const BlockBasedTable* t,
                                           CachableEntry<Block>&& index_block)
    : IndexReaderCommon(t, std::move(index_block)) {
  InitTopIndexEntries();
}

void PartitionIndexReader::InitTopIndexEntries() {
  const auto* rep = table()->rep_;
  const auto& ib = pinned_index_block();
  if (internal_comparator()->user_comparator()->timestamp_size() != 0 ||
      ib.IsEmpty() || ib.GetValue() == nullptr) {
    return;
  }
  IndexBlockIter biter;
  Statistics* kNullStats = nullptr;
  ib.GetValue()->NewIndexIterator(
      internal_comparator()->user_comparator(),
      rep->get_global_seqno(BlockType::kIndex), &biter, kNullStats, true,
      index_has_first_key(), index_key_includes_seq(), index_value_is_full(),
      false /* block_contents_pinned */, user_defined_timestamps_persisted(),
      nullptr /* prefix_index */, BlockBasedTableOptions::kBinary,
      index_value_delta_escape());
  top_index_keys_.reserve(ib.GetValue()->size());
  for (biter.SeekToFirst(); biter.Valid(); biter.Next()) {
    TopIndexEntry e;
    if (UNLIKELY(!AppendTopPartitionKey(&top_index_keys_, biter.key(),
                                        &e.key_offset, &e.key_size))) {
      top_index_entries_.clear();
      top_index_keys_.clear();
      top_index_entries_.shrink_to_fit();
      top_index_keys_.shrink_to_fit();
      return;
    }
    e.payload.handle = biter.value().handle;
    top_index_entries_.push_back(e);
  }
  if (!biter.status().ok()) {
    top_index_entries_.clear();
    top_index_keys_.clear();
  }
  top_index_entries_.shrink_to_fit();
  top_index_keys_.shrink_to_fit();
}

InternalIteratorBase<IndexValue>* PartitionIndexReader::TryNewFastGetIterator(
    const ReadOptions& read_options, IndexBlockIter* iiter_on_stack,
    std::optional<FastPartitionIndexGetIter>* fast_iter_slot,
    GetContext* get_context, BlockCacheLookupContext* lookup_context) const {
  if (top_index_entries_.empty() || iiter_on_stack == nullptr ||
      fast_iter_slot == nullptr) {
    return nullptr;
  }
  if (all_partitions_pinned_ && top_index_entries_.size() == 1) {
    return BlockBasedTable::InitBlockIterator<IndexBlockIter>(
        table()->rep_, top_index_entries_[0].payload.pinned_block,
        BlockType::kIndex, iiter_on_stack, /*block_contents_pinned=*/false);
  }
  fast_iter_slot->emplace(table(), &read_options, get_context, lookup_context,
                          &top_index_entries_, &top_index_keys_,
                          all_partitions_pinned_, index_key_includes_seq(),
                          iiter_on_stack);
  return &(**fast_iter_slot);
}

Status PartitionIndexReader::Create(
    const BlockBasedTable* table, const ReadOptions& ro,
    FilePrefetchBuffer* prefetch_buffer, bool use_cache, bool prefetch,
    bool pin, BlockCacheLookupContext* lookup_context,
    std::unique_ptr<IndexReader>* index_reader) {
  assert(table != nullptr);
  assert(table->get_rep());
  assert(!pin || prefetch);
  assert(index_reader != nullptr);

  CachableEntry<Block> index_block;
  if (prefetch || !use_cache) {
    const Status s =
        ReadIndexBlock(table, prefetch_buffer, ro, use_cache,
                       /*get_context=*/nullptr, lookup_context, &index_block);
    if (!s.ok()) {
      return s;
    }

    if (use_cache && !pin) {
      index_block.Reset();
    }
  }

  index_reader->reset(new PartitionIndexReader(table, std::move(index_block)));

  return Status::OK();
}

InternalIteratorBase<IndexValue>* PartitionIndexReader::NewIterator(
    const ReadOptions& read_options, bool /* disable_prefix_seek */,
    IndexBlockIter* iter, GetContext* get_context,
    BlockCacheLookupContext* lookup_context) {
  const BlockBasedTable::Rep* rep = table()->rep_;
  if (all_partitions_pinned_ && !top_index_entries_.empty()) {
    if (top_index_entries_.size() == 1) {
      return BlockBasedTable::InitBlockIterator<IndexBlockIter>(
          rep, top_index_entries_[0].payload.pinned_block, BlockType::kIndex,
          iter, /*block_contents_pinned=*/false);
    }
    return new OwnedFastPartitionIndexGetIter(table(), &top_index_entries_,
                                              &top_index_keys_,
                                              index_key_includes_seq());
  }

  CachableEntry<Block> index_block;
  const Status s = GetOrReadIndexBlock(get_context, lookup_context,
                                       &index_block, read_options);
  if (!s.ok()) {
    if (iter != nullptr) {
      iter->Invalidate(s);
      return iter;
    }

    return NewErrorInternalIterator<IndexValue>(s);
  }

  InternalIteratorBase<IndexValue>* it = nullptr;

  Statistics* kNullStats = nullptr;
  // Filters are already checked before seeking the index
  if (!partition_map_.empty()) {
    // We don't return pinned data from index blocks, so no need
    // to set `block_contents_pinned`.
    it = NewTwoLevelIterator(
        new BlockBasedTable::PartitionedIndexIteratorState(table(),
                                                           &partition_map_),
        index_block.GetValue()->NewIndexIterator(
            internal_comparator()->user_comparator(),
            rep->get_global_seqno(BlockType::kIndex), nullptr, kNullStats, true,
            index_has_first_key(), index_key_includes_seq(),
            index_value_is_full(), false /* block_contents_pinned */,
            user_defined_timestamps_persisted(), nullptr /* prefix_index */,
            BlockBasedTableOptions::kBinary, index_value_delta_escape()));
  } else {
    ReadOptions ro{read_options};
    // FIXME? Possible regression seen in prefetch_test if this field is
    // propagated
    ro.readahead_size = ReadOptions{}.readahead_size;

    // We don't return pinned data from index blocks, so no need
    // to set `block_contents_pinned`.
    std::unique_ptr<InternalIteratorBase<IndexValue>> index_iter(
        index_block.GetValue()->NewIndexIterator(
            internal_comparator()->user_comparator(),
            rep->get_global_seqno(BlockType::kIndex), nullptr, kNullStats, true,
            index_has_first_key(), index_key_includes_seq(),
            index_value_is_full(), false /* block_contents_pinned */,
            user_defined_timestamps_persisted(), nullptr /* prefix_index */,
            BlockBasedTableOptions::kBinary, index_value_delta_escape()));

    it = new PartitionedIndexIterator(
        table(), ro, *internal_comparator(), std::move(index_iter),
        lookup_context ? lookup_context->caller
                       : TableReaderCaller::kUncategorized);
  }

  assert(it != nullptr);
  index_block.TransferTo(it);

  return it;

  // TODO(myabandeh): Update TwoLevelIterator to be able to make use of
  // on-stack BlockIter while the state is on heap. Currentlly it assumes
  // the first level iter is always on heap and will attempt to delete it
  // in its destructor.
}
Status PartitionIndexReader::CacheDependencies(
    const ReadOptions& ro, bool pin, FilePrefetchBuffer* tail_prefetch_buffer) {
  if (!partition_map_.empty()) {
    // The dependencies are already cached since `partition_map_` is filled in
    // an all-or-nothing manner.
    return Status::OK();
  }
  // Before read partitions, prefetch them to avoid lots of IOs
  BlockCacheLookupContext lookup_context{TableReaderCaller::kPrefetch};
  const BlockBasedTable::Rep* rep = table()->rep_;
  IndexBlockIter biter;
  BlockHandle handle;
  Statistics* kNullStats = nullptr;

  CachableEntry<Block> index_block;
  {
    Status s = GetOrReadIndexBlock(nullptr /* get_context */, &lookup_context,
                                   &index_block, ro);
    if (!s.ok()) {
      return s;
    }
  }

  // We don't return pinned data from index blocks, so no need
  // to set `block_contents_pinned`.
  index_block.GetValue()->NewIndexIterator(
      internal_comparator()->user_comparator(),
      rep->get_global_seqno(BlockType::kIndex), &biter, kNullStats, true,
      index_has_first_key(), index_key_includes_seq(), index_value_is_full(),
      false /* block_contents_pinned */, user_defined_timestamps_persisted(),
      nullptr /* prefix_index */, BlockBasedTableOptions::kBinary,
      index_value_delta_escape());
  // Index partitions are assumed to be consecuitive. Prefetch them all.
  // Read the first block offset
  biter.SeekToFirst();
  if (!biter.Valid()) {
    // Empty index.
    return biter.status();
  }
  handle = biter.value().handle;
  uint64_t prefetch_off = handle.offset();

  // Read the last block's offset
  biter.SeekToLast();
  if (!biter.Valid()) {
    // Empty index.
    return biter.status();
  }
  handle = biter.value().handle;
  uint64_t last_off =
      handle.offset() + BlockBasedTable::BlockSizeWithTrailer(handle);
  uint64_t prefetch_len = last_off - prefetch_off;
  std::unique_ptr<FilePrefetchBuffer> prefetch_buffer;
  if (tail_prefetch_buffer == nullptr || !tail_prefetch_buffer->Enabled() ||
      tail_prefetch_buffer->GetPrefetchOffset() > prefetch_off) {
    rep->CreateFilePrefetchBuffer(ReadaheadParams(), &prefetch_buffer,
                                  /*readaheadsize_cb*/ nullptr,
                                  /*usage=*/FilePrefetchBufferUsage::kUnknown);
    IOOptions opts;
    {
      Status s = rep->file->PrepareIOOptions(ro, opts);
      if (s.ok()) {
        s = prefetch_buffer->Prefetch(opts, rep->file.get(), prefetch_off,
                                      static_cast<size_t>(prefetch_len));
      }
      if (!s.ok()) {
        return s;
      }
    }
  }
  // For saving "all or nothing" to partition_map_
  UnorderedMap<uint64_t, CachableEntry<Block>> map_in_progress;

  // After prefetch, read the partitions one by one
  biter.SeekToFirst();
  size_t partition_count = 0;
  for (; biter.Valid(); biter.Next()) {
    handle = biter.value().handle;
    CachableEntry<Block> block;
    ++partition_count;
    // TODO: Support counter batch update for partitioned index and
    // filter blocks
    FilePrefetchBuffer* const partition_prefetch_buffer =
        prefetch_buffer ? prefetch_buffer.get() : tail_prefetch_buffer;
    Status s = table()->MaybeReadBlockAndLoadToCache(
        partition_prefetch_buffer, ro, handle, rep->decompressor.get(),
        /*for_compaction=*/false, &block.As<Block_kIndex>(),
        /*get_context=*/nullptr, &lookup_context, /*contents=*/nullptr,
        /*async_read=*/false, /*use_block_cache_for_lookup=*/true);
    if (s.ok() && rep->verify_uncached_partition_checksums) {
      s = table()->MaybeVerifyUncachedPartitionChecksum(
          partition_prefetch_buffer, ro, handle, BlockType::kIndex,
          /*block_loaded=*/block.GetValue() != nullptr);
    }

    if (!s.ok()) {
      return s;
    }
    if (block.GetValue() != nullptr) {
      // Might need to "pin" some mmap-read blocks (GetOwnValue) if some
      // partitions are successfully compressed (cached) and some are not
      // compressed (mmap eligible)
      if (block.IsCached() || block.GetOwnValue()) {
        if (pin) {
          map_in_progress[handle.offset()] = std::move(block);
        }
      }
    }
  }
  Status s = biter.status();
  // Save (pin) them only if everything checks out
  if (map_in_progress.size() == partition_count && s.ok()) {
    std::swap(partition_map_, map_in_progress);
    if (!top_index_entries_.empty()) {
      bool all_matched = true;
      for (const TopIndexEntry& te : top_index_entries_) {
        UnorderedMap<uint64_t, CachableEntry<Block>>::const_iterator mit =
            partition_map_.find(te.payload.handle.offset());
        if (mit == partition_map_.end() || mit->second.GetValue() == nullptr) {
          all_matched = false;
          break;
        }
      }
      if (all_matched) {
        for (TopIndexEntry& te : top_index_entries_) {
          te.payload.pinned_block =
              partition_map_[te.payload.handle.offset()].GetValue();
        }
        all_partitions_pinned_ = true;
      }
    }
  }
  return s;
}

void PartitionIndexReader::EraseFromCacheBeforeDestruction(
    uint32_t uncache_aggressiveness) {
  // NOTE: essentially a copy of
  // PartitionedFilterBlockReader::EraseFromCacheBeforeDestruction
  if (uncache_aggressiveness > 0) {
    CachableEntry<Block> top_level_block;

    ReadOptions ro_no_io;
    ro_no_io.read_tier = ReadTier::kBlockCacheTier;
    GetOrReadIndexBlock(/*get_context=*/nullptr,
                        /*lookup_context=*/nullptr, &top_level_block, ro_no_io)
        .PermitUncheckedError();

    if (!partition_map_.empty()) {
      // All partitions present if any
      for (auto& e : partition_map_) {
        e.second.ResetEraseIfLastRef();
      }
    } else if (!top_level_block.IsEmpty()) {
      IndexBlockIter biter;
      const InternalKeyComparator* const comparator = internal_comparator();
      Statistics* kNullStats = nullptr;
      top_level_block.GetValue()->NewIndexIterator(
          comparator->user_comparator(),
          table()->get_rep()->get_global_seqno(BlockType::kIndex), &biter,
          kNullStats, true /* total_order_seek */, index_has_first_key(),
          index_key_includes_seq(), index_value_is_full(),
          false /* block_contents_pinned */,
          user_defined_timestamps_persisted(), nullptr /* prefix_index */,
          BlockBasedTableOptions::kBinary, index_value_delta_escape());

      UncacheAggressivenessAdvisor advisor(uncache_aggressiveness);
      for (biter.SeekToFirst(); biter.Valid() && advisor.ShouldContinue();
           biter.Next()) {
        bool erased = table()->EraseFromCache(biter.value().handle);
        advisor.Report(erased);
      }
      biter.status().PermitUncheckedError();
    }
    top_level_block.ResetEraseIfLastRef();
  }
  // Might be needed to un-cache a pinned top-level block
  BlockBasedTable::IndexReaderCommon::EraseFromCacheBeforeDestruction(
      uncache_aggressiveness);
}
}  // namespace ROCKSDB_NAMESPACE
