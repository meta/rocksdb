//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "table/block_based/block_cache.h"

#include <limits>

#include "table/block_based/block_based_table_reader.h"
#include "table/block_based/block_builder.h"
#include "table/block_based/data_block_footer.h"
#include "table/block_based/reader_common.h"
#include "table/key_prefix_mapping.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {

// In-memory blocks obey the same 32-bit offsets as the on-disk encoding.
// Budget for a full key/value and the restart/header, even when delta encoded.
Status AddMappedEntry(BlockBuilder* out, const Slice& key, const Slice& value) {
  constexpr uint64_t kMaxBlockSize = std::numeric_limits<uint32_t>::max();
  constexpr uint64_t kEntryOverhead = 32;
  if (key.size() > kMaxBlockSize || value.size() > kMaxBlockSize ||
      out->CurrentSizeEstimate() + uint64_t{key.size()} + value.size() +
              kEntryOverhead >
          kMaxBlockSize) {
    return Status::NotSupported("Mapped SST block exceeds maximum size");
  }
  out->Add(key, value);
  return Status::OK();
}

}  // namespace

// Materialize destination blocks only after the physical block has been read
// and verified. These blocks are not serialized to a lower cache tier.
Status BlockCreateContext::Remap(BlockType type,
                                 BlockContents* contents) const {
  const SstKeyPrefixMapping& mapping = *key_prefix_mapping;
  const bool is_index =
      type == BlockType::kIndex || type == BlockType::kFilterPartitionIndex;
  const bool is_range = type == BlockType::kRangeDeletion;
  const uint32_t source_restart_interval =
      is_index ? index_block_restart_interval
               : (is_range ? 1 : data_block_restart_interval);
  Block source(std::move(*contents), /*read_amp_bytes_per_bit=*/0,
               /*statistics=*/nullptr, source_restart_interval);
  if (source.size() == 0) {
    return Status::Corruption("Invalid mapped SST block contents");
  }
  const bool has_first_key = type == BlockType::kIndex && index_has_first_key;
  const bool internal_key = !is_index || index_key_includes_seq;
  constexpr uint32_t kMaxRestartInterval = std::numeric_limits<int>::max();
  if (data_block_restart_interval > kMaxRestartInterval) {
    return Status::Corruption("Invalid data block restart interval");
  }
  const int restart_interval =
      is_range || is_index
          ? 1
          : (data_block_restart_interval > 0
                 ? static_cast<int>(data_block_restart_interval)
                 : table_options->block_restart_interval);
  BlockBuilder out(
      restart_interval, /*use_delta_encoding=*/true,
      is_index && !index_value_is_full,
      is_index || is_range ? BlockBasedTableOptions::kDataBlockBinarySearch
                           : source.IndexType(),
      table_options->data_block_hash_table_util_ratio, /*ts_sz=*/0,
      /*persist_user_defined_timestamps=*/true, /*is_user_key=*/!internal_key,
      type == BlockType::kData && separate_key_value_in_data_block,
      /*statistics=*/nullptr, /*uniform_cv_threshold=*/0.0,
      /*use_common_prefix=*/false);
  Status s;
  std::string key;
  InternalKey lower_bound;
  if (mapping.bounded) {
    lower_bound.Set(mapping.source_prefix, kMaxSequenceNumber,
                    kValueTypeForSeek);
  }
  if (is_index) {
    IndexBlockIter iter;
    source.NewIndexIterator(
        raw_ucmp, kDisableGlobalSequenceNumber, &iter, /*stats=*/nullptr,
        /*total_order_seek=*/true, has_first_key, internal_key,
        index_value_is_full, /*block_contents_pinned=*/false,
        /*user_defined_timestamps_persisted=*/true, /*prefix_index=*/nullptr,
        BlockBasedTableOptions::BlockSearchType::kBinary,
        index_value_delta_escape);
    std::string first_key, encoded_value;
    uint32_t index_entries = 0;
    if (mapping.bounded) {
      // The first separator at/after the lower fence can point to a block
      // that straddles it. The data-block projection removes earlier keys.
      iter.Seek(lower_bound.Encode());
    } else {
      iter.SeekToFirst();
    }
    for (; iter.Valid(); iter.Next()) {
      if (index_entries == DataBlockFooter::kMaxNumRestarts) {
        return Status::NotSupported("Mapped SST index has too many entries");
      }
      ++index_entries;
      const Slice user_key = iter.user_key();
      const bool in_prefix = user_key.starts_with(mapping.source_prefix);
      if (in_prefix) {
        s = MapSstPrefixKey(mapping, iter.key(), true, internal_key, &key);
        if (!s.ok()) {
          return s;
        }
      } else {
        // The first separator at/after the upper fence can still route to
        // the last in-range keys. For an exclusive file, only the final
        // separator may be outside the prefix (e.g. a shortened successor).
        if (raw_ucmp->Compare(mapping.source_prefix, mapping.source_limit) >=
                0 ||
            user_key.compare(mapping.source_limit) < 0) {
          return Status::Corruption("Unexpected mapped SST index separator");
        }
        key = mapping.target_limit;
        if (internal_key) {
          PutFixed64(
              &key, PackSequenceAndType(kMaxSequenceNumber, kValueTypeForSeek));
        }
      }
      IndexValue entry;
      if (index_value_is_full) {
        Slice encoded = iter.raw_value();
        s = entry.DecodeFrom(&encoded, has_first_key, nullptr);
        if (!s.ok()) {
          return s;
        }
      } else {
        entry = iter.value();
      }
      first_key.clear();
      if (!entry.first_internal_key.empty()) {
        if (entry.first_internal_key.size() < kNumInternalBytes) {
          return Status::Corruption("Invalid mapped SST first-key hint");
        }
        if (ExtractUserKey(entry.first_internal_key)
                .starts_with(mapping.source_prefix)) {
          s = MapSstPrefixKey(mapping, entry.first_internal_key, true, true,
                              &first_key);
          if (!s.ok()) {
            return s;
          }
        } else if (!mapping.bounded) {
          return Status::Corruption("First-key hint outside mapped SST prefix");
        }
        // If a bounded block starts outside the view, the first visible key
        // is not known from the index. Leave the optional hint empty.
      }
      encoded_value.clear();
      // Every entry is a restart; values use full handles even if the SST
      // normally uses delta encoding. The iterator still uses the SST codec.
      IndexValue(entry.handle, first_key)
          .EncodeTo(&encoded_value, has_first_key, nullptr);
      s = AddMappedEntry(&out, key, encoded_value);
      if (!s.ok()) {
        return s;
      }
      if (!in_prefix) {
        if (!mapping.bounded) {
          iter.Next();
          if (iter.Valid()) {
            return Status::Corruption(
                "Nonterminal separator outside mapped SST");
          }
        }
        break;
      }
    }
    s = iter.status();
  } else {
    DataBlockIter iter;
    source.NewDataIterator(raw_ucmp, kDisableGlobalSequenceNumber, &iter);
    std::string end, clipped_key;
    if (mapping.bounded && !is_range) {
      iter.Seek(lower_bound.Encode());
    } else {
      // A tombstone can start before the view and end inside it.
      iter.SeekToFirst();
    }
    for (; iter.Valid(); iter.Next()) {
      const Slice physical_key = iter.key();
      if (physical_key.size() < kNumInternalBytes) {
        return Status::Corruption("Invalid mapped SST internal key");
      }
      const Slice user_key = ExtractUserKey(physical_key);
      Slice start = user_key;
      Slice value = iter.value();
      if (is_range) {
        if (raw_ucmp->Compare(start, value) >= 0) {
          return Status::Corruption("Invalid mapped SST range tombstone");
        }
        if (mapping.bounded) {
          if (start.compare(mapping.source_prefix) < 0) {
            start = mapping.source_prefix;
          }
          if (value.compare(mapping.source_limit) > 0) {
            value = mapping.source_limit;
          }
          if (start.compare(value) >= 0) {
            continue;
          }
        }
      } else if (mapping.bounded && !start.starts_with(mapping.source_prefix)) {
        // The forward seek already excluded keys before the lower fence.
        break;
      }
      if (!start.starts_with(mapping.source_prefix)) {
        return Status::Corruption("Record starts outside mapped SST prefix");
      }
      Slice key_to_map = physical_key;
      if (start != user_key) {
        clipped_key.assign(start.data(), start.size());
        clipped_key.append(physical_key.data() + user_key.size(),
                           kNumInternalBytes);
        key_to_map = clipped_key;
      }
      s = MapSstPrefixKey(mapping, key_to_map, true, true, &key);
      if (!s.ok()) {
        return s;
      }
      if (is_range) {
        s = MapSstPrefixKey(mapping, value, true, false, &end);
        if (!s.ok()) {
          return s;
        }
        value = end;
      }
      s = AddMappedEntry(&out, key, value);
      if (!s.ok()) {
        return s;
      }
    }
    s = iter.status();
  }
  if (!s.ok()) {
    return s;
  }
  const Slice logical = out.Finish();
  *contents = BlockContents(
      AllocateAndCopyBlock(logical, GetMemoryAllocator(*table_options)),
      logical.size());
  return Status::OK();
}

void BlockCreateContext::Create(std::unique_ptr<Block_kData>* parsed_out,
                                BlockContents&& block) {
  parsed_out->reset(new Block_kData(std::move(block),
                                    table_options->read_amp_bytes_per_bit,
                                    statistics, data_block_restart_interval));
  parsed_out->get()->InitializeDataBlockProtectionInfo(protection_bytes_per_key,
                                                       raw_ucmp);
  if (check_common_prefix) {
    parsed_out->get()->InitializeDataBlockCommonPrefixCheck();
  }
}
void BlockCreateContext::Create(std::unique_ptr<Block_kIndex>* parsed_out,
                                BlockContents&& block) {
  parsed_out->reset(
      new Block_kIndex(std::move(block),
                       /*read_amp_bytes_per_bit*/ 0, statistics,
                       key_prefix_mapping ? 1 : index_block_restart_interval));
  parsed_out->get()->InitializeIndexBlockProtectionInfo(
      protection_bytes_per_key, raw_ucmp, index_value_is_full,
      index_has_first_key, index_value_delta_escape);
  if (check_common_prefix) {
    parsed_out->get()->InitializeIndexBlockCommonPrefixCheck(
        raw_ucmp, index_key_includes_seq, index_value_is_full,
        index_has_first_key, index_value_delta_escape);
  }
}
void BlockCreateContext::Create(
    std::unique_ptr<Block_kFilterPartitionIndex>* parsed_out,
    BlockContents&& block) {
  parsed_out->reset(new Block_kFilterPartitionIndex(
      std::move(block), /*read_amp_bytes_per_bit*/ 0, statistics,
      key_prefix_mapping ? 1 : index_block_restart_interval));
  parsed_out->get()->InitializeIndexBlockProtectionInfo(
      protection_bytes_per_key, raw_ucmp, index_value_is_full,
      index_has_first_key, index_value_delta_escape);
  if (check_common_prefix) {
    // Same iterator parameters as
    // PartitionedFilterBlockReader::NewFilterPartitionIndexIterator().
    parsed_out->get()->InitializeIndexBlockCommonPrefixCheck(
        raw_ucmp, index_key_includes_seq, index_value_is_full,
        /*index_has_first_key=*/false, index_value_delta_escape);
  }
}
void BlockCreateContext::Create(
    std::unique_ptr<Block_kRangeDeletion>* parsed_out, BlockContents&& block) {
  parsed_out->reset(new Block_kRangeDeletion(
      std::move(block), /*read_amp_bytes_per_bit*/ 0, statistics));
}
void BlockCreateContext::Create(std::unique_ptr<Block_kMetaIndex>* parsed_out,
                                BlockContents&& block) {
  parsed_out->reset(new Block_kMetaIndex(
      std::move(block), /*read_amp_bytes_per_bit*/ 0, statistics));
  parsed_out->get()->InitializeMetaIndexBlockProtectionInfo(
      protection_bytes_per_key);
}

void BlockCreateContext::Create(
    std::unique_ptr<Block_kUserDefinedIndex>* parsed_out,
    BlockContents&& block) {
  parsed_out->reset(new Block_kUserDefinedIndex(std::move(block)));
}

void BlockCreateContext::Create(
    std::unique_ptr<ParsedFullFilterBlock>* parsed_out, BlockContents&& block) {
  parsed_out->reset(new ParsedFullFilterBlock(
      table_options->filter_policy.get(), std::move(block)));
}

void BlockCreateContext::Create(std::unique_ptr<DecompressorDict>* parsed_out,
                                BlockContents&& block) {
  parsed_out->reset(new DecompressorDict(
      block.data, std::move(block.allocation), *decompressor));
}

namespace {
// For getting SecondaryCache-compatible helpers from a BlockType. This is
// useful for accessing block cache in untyped contexts, such as for generic
// cache warming in table builder.
const std::array<const Cache::CacheItemHelper*,
                 static_cast<unsigned>(BlockType::kInvalid) + 1>
    kCacheItemFullHelperForBlockType{{
        BlockCacheInterface<Block_kData>::GetFullHelper(),
        BlockCacheInterface<ParsedFullFilterBlock>::GetFullHelper(),
        BlockCacheInterface<Block_kFilterPartitionIndex>::GetFullHelper(),
        nullptr,  // kProperties
        BlockCacheInterface<DecompressorDict>::GetFullHelper(),
        BlockCacheInterface<Block_kRangeDeletion>::GetFullHelper(),
        nullptr,  // kHashIndexPrefixes
        nullptr,  // kHashIndexMetadata
        nullptr,  // kMetaIndex (not yet stored in block cache)
        BlockCacheInterface<Block_kIndex>::GetFullHelper(),
        BlockCacheInterface<Block_kUserDefinedIndex>::GetFullHelper(),
        nullptr,  // kInvalid
    }};

// For getting basic helpers from a BlockType (no SecondaryCache support)
const std::array<const Cache::CacheItemHelper*,
                 static_cast<unsigned>(BlockType::kInvalid) + 1>
    kCacheItemBasicHelperForBlockType{{
        BlockCacheInterface<Block_kData>::GetBasicHelper(),
        BlockCacheInterface<ParsedFullFilterBlock>::GetBasicHelper(),
        BlockCacheInterface<Block_kFilterPartitionIndex>::GetBasicHelper(),
        nullptr,  // kProperties
        BlockCacheInterface<DecompressorDict>::GetBasicHelper(),
        BlockCacheInterface<Block_kRangeDeletion>::GetBasicHelper(),
        nullptr,  // kHashIndexPrefixes
        nullptr,  // kHashIndexMetadata
        nullptr,  // kMetaIndex (not yet stored in block cache)
        BlockCacheInterface<Block_kIndex>::GetBasicHelper(),
        BlockCacheInterface<Block_kUserDefinedIndex>::GetBasicHelper(),
        nullptr,  // kInvalid
    }};
}  // namespace

const Cache::CacheItemHelper* GetCacheItemHelper(
    BlockType block_type, CacheTier lowest_used_cache_tier) {
  if (lowest_used_cache_tier > CacheTier::kVolatileTier) {
    return kCacheItemFullHelperForBlockType[static_cast<unsigned>(block_type)];
  } else {
    return kCacheItemBasicHelperForBlockType[static_cast<unsigned>(block_type)];
  }
}

}  // namespace ROCKSDB_NAMESPACE
