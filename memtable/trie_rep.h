//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include "rocksdb/memtablerep.h"

namespace ROCKSDB_NAMESPACE {

// This creates MemTableReps backed by an adaptive radix trie over an
// order-preserving byte encoding of internal keys. Trie nodes store a shared
// key prefix once (with store_keys_once, entries drop it too, which can cut
// memtable memory), and lookups cost O(key length) instead of O(key length *
// log number of entries).
//
// The trie orders entries by path bytes derived from the key, so it supports
// the bytewise and reverse bytewise user comparators, without timestamps or
// with 8-byte timestamps (BytewiseComparatorWithU64Ts and
// ReverseBytewiseComparatorWithU64Ts). ValidateOptions() rejects any other
// comparator with NotSupported.
//
// Inserts are single-writer: DB::Open requires
// allow_concurrent_memtable_write=false, so the write group leader inserts
// each group's batches. Reads and iterators never block and may run
// concurrently with the writer.
//
// Tailing iterators (ReadOptions::tailing) are supported: they check an
// insert counter before and after each walk and redo the walk (a seek from the
// root, a Next() step from the current entry) if an insert overlapped it, so a
// step never
// skips an entry and then returns a later one. Other iterators skip the check
// (entries inserted after they are positioned are newer than their snapshot).
// Each insert pays one or two extra stores.
//
// Range estimates leave out a trie memtable's point entries:
// ApproximateNumEntries() returns 0, so DB::GetApproximateMemTableStats() and
// DB::GetApproximateSizes() with memtables included count from a trie memtable
// only its range tombstones (kept in a skip list), each at the memtable's
// average entry size. Estimates
// for ranges whose data is still mostly in a trie memtable (recently written
// keys, a new column family) can be near 0. Applications that rely on these
// estimates for such ranges should use the skip list.
//
// EXPERIMENTAL options for TrieRep. They can be set by name, for example
// "memtable_factory={id=trie;store_keys_once=true}", and are saved in the
// OPTIONS file.
struct TrieRepOptions {
  static const char* kName() { return "TrieRepOptions"; }

  // Keep each entry's key bytes once: only the key bytes below the entry's
  // place in the trie when it is inserted are stored with the value, since
  // the trie path above it already spells out the rest, saving memory roughly
  // in proportion to how long a prefix keys share. The stored bytes are fixed
  // at insert: a later insert that moves the entry's place deeper does not
  // shrink them, and may copy some of them into a new node's prefix.
  //
  // Costs: iterators rebuild each key when they move, and DBIter copies it.
  // With ReadOptions::pin_data, an iterator instead copies each key it visits
  // into the DB iterator's arena, so keys stay valid until the iterator is
  // destroyed, at a memory cost that grows with the keys visited.
  // With paranoid_memory_checks, each entry also keeps a 1-byte check of its
  // key.
  //
  // Integrity (read before enabling): the key bytes above an entry's place
  // are kept only once, in the trie's nodes, so one corrupted node byte (for
  // example a memory bit flip) changes the rebuilt keys of every entry below
  // that node, and those keys stay in order. With the default options
  // (memtable_protection_bytes_per_key == 0 and paranoid_memory_checks off),
  // nothing checks rebuilt keys: reads of the original keys silently miss the
  // memtable, and a flush permanently writes the changed keys to the SST
  // file. With a skip list or the default trie mode, the same corruption
  // changes one entry. To detect it, set one of:
  // - memtable_protection_bytes_per_key > 0: reads and flushes verify each
  //   rebuilt key against its entry checksum, and fail with Corruption;
  // - paranoid_memory_checks: each entry keeps a 1-byte key check (misses
  //   about 1 in 256 corruptions), and reads and flushes fail with
  //   Corruption.
  // Neither is required, so that users who accept the risk do not pay for
  // the checks. Off by default.
  bool store_keys_once = false;
};

class TrieRepFactory : public MemTableRepFactory {
 public:
  TrieRepFactory();
  explicit TrieRepFactory(const TrieRepOptions& options);

  // Methods for Configurable/Customizable class overrides
  static const char* kClassName() { return "TrieRepFactory"; }
  static const char* kNickName() { return "trie"; }
  const char* Name() const override { return kClassName(); }
  const char* NickName() const override { return kNickName(); }

  // Methods for MemTableRepFactory class overrides
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&, Allocator*,
                                 const SliceTransform*,
                                 Logger* logger) override;
  MemTableRep* CreateMemTableRepWithOptions(
      const MemTableRep::KeyComparator&, Allocator*, const SliceTransform*,
      Logger* logger, uint32_t column_family_id,
      const MemTableRepOptions& rep_options) override;

  bool IsInsertConcurrentlySupported() const override { return false; }

  bool CanHandleDuplicatedKey() const override { return true; }

  // MemPurge decides from a uniform sample of memtable entries. A trie keeps no
  // per-subtree entry counts, so a uniform sample means walking every entry,
  // which MemPurge would do under the DB mutex, and cheap random descents
  // over-sample small subtrees (a key with many versions is under-sampled),
  // which skews the garbage estimate. So experimental_mempurge_threshold > 0
  // is rejected with NotSupported, as is any comparator other than the
  // supported comparators (see the comment above TrieRepOptions).
  Status ValidateOptions(const DBOptions& db_opts,
                         const ColumnFamilyOptions& cf_opts) const override;

  // Reps use custom key storage only with store_keys_once.
  bool UseCustomKeyStorage() const override { return options_.store_keys_once; }

 private:
  TrieRepOptions options_;
};

MemTableRepFactory* NewTrieRepFactory();
MemTableRepFactory* NewTrieRepFactory(const TrieRepOptions& options);

}  // namespace ROCKSDB_NAMESPACE
