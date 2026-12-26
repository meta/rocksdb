//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once
#include <functional>
#include <memory>
#include <vector>

#include "db/range_tombstone_fragmenter.h"
#if USE_COROUTINES
#include "folly/coro/Coroutine.h"
#include "folly/coro/Task.h"
#endif
#include "rocksdb/slice_transform.h"
#include "rocksdb/table_reader_caller.h"
#include "table/get_context.h"
#include "table/internal_iterator.h"
#include "table/multiget_context.h"
#include "util/coro_utils.h"

namespace ROCKSDB_NAMESPACE {

struct BlobReference;
struct BlobReferenceGroup;

class Iterator;
struct ParsedInternalKey;
class Slice;
class Arena;
struct ReadOptions;
struct TableProperties;
class GetContext;
class MultiGetContext;

// A Table (also referred to as SST) is a sorted map from strings to strings.
// Tables are immutable and persistent.  A Table may be safely accessed from
// multiple threads without external synchronization. Table readers are used
// for reading various types of table formats supported by rocksdb including
// BlockBasedTable, PlainTable and CuckooTable format.
class TableReader {
 public:
  virtual ~TableReader() = default;

  // Returns a new iterator over the table contents.
  // The result of NewIterator() is initially invalid (caller must
  // call one of the Seek methods on the iterator before using it).
  //
  // read_options: Must outlive the returned iterator.
  // arena: If not null, the arena needs to be used to allocate the Iterator.
  //        When destroying the iterator, the caller will not call "delete"
  //        but Iterator::~Iterator() directly. The destructor needs to destroy
  //        all the states but those allocated in arena.
  // skip_filters: disables checking the bloom filters even if they exist. This
  //               option is effective only for block-based table format.
  // compaction_readahead_size: its value will only be used if caller =
  // kCompaction
  virtual InternalIterator* NewIterator(
      const ReadOptions& read_options, const SliceTransform* prefix_extractor,
      Arena* arena, bool skip_filters, TableReaderCaller caller,
      size_t compaction_readahead_size = 0,
      bool allow_unprepared_value = false) = 0;

  // Same as NewIterator(), for an iterator whose first operation will be
  // Seek(seek_target). Returns nullptr instead when the table can tell, from
  // the prefix filter alone, that the seek would find nothing in this table.
  // That filtered seek is recorded in statistics as if it ran on an iterator.
  // A returned iterator may skip the prefix check on its first Seek() because
  // it already ran here, so that Seek() must be the first operation and use
  // the same target and read_options.
  virtual InternalIterator* NewIteratorForSeek(
      const ReadOptions& read_options, const SliceTransform* prefix_extractor,
      Arena* arena, bool skip_filters, TableReaderCaller caller,
      size_t compaction_readahead_size, bool allow_unprepared_value,
      const Slice& /*seek_target*/) {
    return NewIterator(read_options, prefix_extractor, arena, skip_filters,
                       caller, compaction_readahead_size,
                       allow_unprepared_value);
  }

  // read_options.snapshot needs to outlive this call.
  virtual FragmentedRangeTombstoneIterator* NewRangeTombstoneIterator(
      const ReadOptions& /*read_options*/) {
    return nullptr;
  }

  virtual FragmentedRangeTombstoneIterator* NewRangeTombstoneIterator(
      SequenceNumber /* read_seqno */, const Slice* /* timestamp */) {
    return nullptr;
  }

  // Given a key, return an approximate byte offset in the file where
  // the data for that key begins (or would begin if the key were
  // present in the file).  The returned value is in terms of file
  // bytes, and so includes effects like compression of the underlying data.
  // E.g., the approximate offset of the last key in the table will
  // be close to the file length.
  // TODO(peterd): Since this function is only used for approximate size
  // from beginning of file, reduce code duplication by removing this
  // function and letting ApproximateSize take optional start and end, so
  // that absolute start and end can be specified and optimized without
  // key / index work.
  virtual uint64_t ApproximateOffsetOf(const ReadOptions& read_options,
                                       const Slice& key,
                                       TableReaderCaller caller) = 0;

  // Given start and end keys, return the approximate data size in the file
  // between the keys. The returned value is in terms of file bytes, and so
  // includes effects like compression of the underlying data and applicable
  // portions of metadata including filters and indexes. Nullptr for start or
  // end (or both) indicates absolute start or end of the table.
  virtual uint64_t ApproximateSize(const ReadOptions& read_options,
                                   const Slice& start, const Slice& end,
                                   TableReaderCaller caller) = 0;

  // Like ApproximateSize(), but when supported by the table format, refines
  // small ranges (see BlockBasedTable::ApproximateSizeSubBlock() for Cases 1-4
  // and error rules) by seeking within boundary data blocks (with
  // `fill_cache = false`).
  //
  // Returns true and writes `*out_size` when handled by this table format;
  // returns false when this table format does not support sub-block refinement
  // so the caller can fall back to its default per-file estimation path.
  // When `end_past_file` is true, the caller has already determined that `end`
  // is strictly past the table's largest key.
  // Non-cache-miss data-block read errors are recorded in `*out_status` when
  // non-null.
  virtual bool ApproximateSizeSubBlock(
      const ReadOptions& /*read_options*/, const Slice& /*start*/,
      const Slice& /*end*/, TableReaderCaller /*caller*/,
      bool /*block_cache_only*/, bool /*end_past_file*/, uint64_t* /*out_size*/,
      Status* /*out_status*/) {
    return false;
  }

  struct Anchor {
    Anchor(const Slice& _user_key, size_t _range_size)
        : user_key(_user_key.ToStringView()), range_size(_range_size) {}
    std::string user_key;
    size_t range_size;
  };

  // Now try to return approximately 128 anchor keys.
  // The last one tends to be the largest key.
  virtual Status ApproximateKeyAnchors(const ReadOptions& /*read_options*/,
                                       std::vector<Anchor>& /*anchors*/) {
    return Status::NotSupported("ApproximateKeyAnchors() not supported.");
  }

  // Set up the table for Compaction. Might change some parameters with
  // posix_fadvise
  virtual void SetupForCompaction() = 0;

  virtual std::shared_ptr<const TableProperties> GetTableProperties() const = 0;

  // The functions below read the exact blob reference metadata of an SST (see
  // db/blob/blob_reference_metadata.h). `expected_descriptor` is the encoded
  // descriptor that the caller expects, for example the copy in the MANIFEST.
  // A different descriptor in the table properties is Corruption. The defaults
  // return NotSupported, because enable_blob_indirection requires a
  // block-based table.

  // Reads and validates every reference data block without scanning the
  // table's key/value entries, including blocks of legacy direct references.
  virtual Status VerifyBlobReferenceMetadata(
      const ReadOptions& read_options, const Slice& expected_descriptor) const {
    (void)read_options;
    (void)expected_descriptor;
    return Status::NotSupported(
        "Exact blob reference metadata is not supported");
  }

  // Scans every internal entry of the table (all versions) and calls `visit`
  // with the blob reference of each BlobIndex that points to a blob file, in
  // plain blob values and in the blob columns of wide-column entities. The
  // references are built with BlobReference::FromTableEntry(), so they are
  // what the reference metadata collector receives when the table is built.
  // Same-file (embedded) blob records are not resolved and not reported.
  // Stops at the first non-OK status, from the scan or from `visit`, and
  // returns it. This scan is for tests and stress checks, not for production
  // reads: it reads every data block.
  virtual Status ForEachBlobReferenceInEntries(
      const ReadOptions& read_options,
      const std::function<Status(const BlobReference&)>& visit) const {
    (void)read_options;
    (void)visit;
    return Status::NotSupported(
        "Exact blob reference metadata is not supported");
  }

  // Checks that the reference metadata lists exactly the references of the
  // table's entries (ForEachBlobReferenceInEntries()). Both are sorted in
  // metadata order and compared field by field: class, generation, origin,
  // original offset, stored size, compression and record bytes. A missing,
  // extra or different reference is Corruption that names the SST file number
  // and the first difference. For tests and stress checks only, like
  // ForEachBlobReferenceInEntries().
  virtual Status VerifyBlobReferencesMatchEntries(
      const ReadOptions& read_options, const Slice& expected_descriptor) const {
    (void)read_options;
    (void)expected_descriptor;
    return Status::NotSupported(
        "Exact blob reference metadata is not supported");
  }

  // The blob reference census uses this to learn which blob files an SST
  // references when it has no summary in memory. It reads the exact blob
  // reference index block of this SST and sets `*groups` to the groups that are
  // not kDirect, in key order. The census does not track kDirect references.
  // Only the index block is read: it holds the totals of every group, so no
  // data block is needed.
  // - `expected_descriptor` is the descriptor that the MANIFEST holds for this
  //   SST. A different descriptor in the table properties is Corruption.
  // - When set, `before_allocation` gets the size in bytes of the group buffer
  //   before the buffer is allocated, so the caller can charge the memory
  //   first. If it returns non-OK, this function returns that status.
  //
  // The default returns NotSupported, because enable_blob_indirection requires
  // a block-based table.
  virtual Status ReadBlobReferenceGroups(
      const ReadOptions& read_options, const Slice& expected_descriptor,
      const std::function<Status(size_t buffer_bytes)>& before_allocation,
      std::vector<BlobReferenceGroup>* groups) const {
    (void)read_options;
    (void)expected_descriptor;
    (void)before_allocation;
    (void)groups;
    return Status::NotSupported(
        "Exact blob reference metadata is not supported");
  }

  // Prepare work that can be done before the real Get()
  virtual void Prepare(const Slice& /*target*/) {}

  // Report an approximation of how much memory has been used.
  virtual size_t ApproximateMemoryUsage() const = 0;

  // Calls get_context->SaveValue() repeatedly, starting with
  // the entry found after a call to Seek(key), until it returns false.
  // May not make such a call if filter policy says that key is not present.
  //
  // get_context->MarkKeyMayExist needs to be called when it is configured to be
  // memory only and the key is not found in the block cache.
  //
  // readOptions is the options for the read
  // key is the key to search for
  // skip_filters: disables checking the bloom filters even if they exist. This
  //               option is effective only for block-based table format.
  virtual Status Get(const ReadOptions& readOptions, const Slice& key,
                     GetContext* get_context,
                     const SliceTransform* prefix_extractor,
                     bool skip_filters = false) = 0;

#if USE_COROUTINES
  virtual folly::coro::Task<Status> GetCoroutine(
      const ReadOptions& readOptions, const Slice& key, GetContext* get_context,
      const SliceTransform* prefix_extractor, bool skip_filters = false) {
    co_return Get(readOptions, key, get_context, prefix_extractor,
                  skip_filters);
  }
#endif  // USE_COROUTINES

  // Use bloom filters in the table file, if present, to filter out keys. The
  // mget_range will be updated to skip keys that get a negative result from
  // the filter lookup.
  virtual Status MultiGetFilter(const ReadOptions& /*readOptions*/,
                                const SliceTransform* /*prefix_extractor*/,
                                MultiGetContext::Range* /*mget_range*/) {
    return Status::NotSupported();
  }

  virtual void MultiGet(const ReadOptions& readOptions,
                        const MultiGetContext::Range* mget_range,
                        const SliceTransform* prefix_extractor,
                        bool skip_filters = false) {
    for (auto iter = mget_range->begin(); iter != mget_range->end(); ++iter) {
      *iter->s = Get(readOptions, iter->ikey, iter->get_context,
                     prefix_extractor, skip_filters);
    }
  }

#if USE_COROUTINES
  virtual folly::coro::Task<void> MultiGetCoroutine(
      const ReadOptions& readOptions, const MultiGetContext::Range* mget_range,
      const SliceTransform* prefix_extractor, bool skip_filters = false) {
    MultiGet(readOptions, mget_range, prefix_extractor, skip_filters);
    co_return;
  }
#endif  // USE_COROUTINES

  // Prefetch data corresponding to a give range of keys
  // Typically this functionality is required for table implementations that
  // persists the data on a non volatile storage medium like disk/SSD
  virtual Status Prefetch(const ReadOptions& /* read_options */,
                          const Slice* begin = nullptr,
                          const Slice* end = nullptr) {
    (void)begin;
    (void)end;
    // Default implementation is NOOP.
    // The child class should implement functionality when applicable
    return Status::OK();
  }

  // convert db file to a human readable form
  virtual Status DumpTable(WritableFile* /*out_file*/,
                           bool /*show_sequence_number_type*/ = false) {
    return Status::NotSupported("DumpTable() not supported");
  }

  // check whether there is corruption in this db file
  virtual Status VerifyChecksum(const ReadOptions& /*read_options*/,
                                TableReaderCaller /*caller*/,
                                bool /*meta_blocks_only*/ = false) {
    return Status::NotSupported("VerifyChecksum() not supported");
  }

  // Tell the reader that the file should now be obsolete, e.g. as a hint
  // to delete relevant cache entries on destruction. (It might not be safe
  // to "unpin" cache entries until destruction time.) NOTE: must be thread
  // safe because multiple table cache references might all mark this file as
  // obsolete when they are released (the last of which destroys this reader).
  virtual void MarkObsolete(uint32_t /*uncache_aggressiveness*/) {
    // no-op as default
  }
};

}  // namespace ROCKSDB_NAMESPACE
