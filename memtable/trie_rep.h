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
// The trie orders entries by raw bytes, so it requires the default bytewise
// user comparator without user timestamps. When the comparator is anything
// else, CreateMemTableRep logs a warning and falls back to a SkipListRep
// rather than risk misordering entries.
//
// Inserts are single-writer: DB::Open requires
// allow_concurrent_memtable_write=false, so the write group leader inserts
// each group's batches. Reads and iterators never block and may run
// concurrently with the writer.
//
// Tailing iterators (ReadOptions::tailing) are not supported: a trie iterator
// resumes from the node path it saved, so it can miss entries inserted after
// it was positioned. DB::NewIterator returns NotSupported for them.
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
  // This is a behavior change, not just a speed/memory tradeoff, which is why
  // it is an option rather than always on: iterator keys are rebuilt on each
  // move and are not pinned (MemTableRep::Iterator::IsKeyPinned() is false,
  // so DB iterators do not pin memtable keys even with ReadOptions::pin_data),
  // and memtables with inplace_update_support, paranoid_memory_checks or
  // memtable_verify_per_key_checksum_on_seek fall back to a skip list. Off by
  // default.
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

  bool IsInsertConcurrentlySupported() const override { return false; }

  bool CanHandleDuplicatedKey() const override { return true; }

  // A TrieIterator walks the node path it saved when it was positioned, so it
  // can miss entries inserted later (for example when an insert splits a
  // slot into a new node, or grows a full node by copying it).
  bool IsTailingIteratorSupported() const override { return false; }

  // MemPurge decides from a uniform sample of memtable entries. A trie keeps no
  // per-subtree entry counts, so a uniform sample means walking every entry,
  // which MemPurge would do under the DB mutex, and cheap random descents
  // over-sample small subtrees (a key with many versions is under-sampled),
  // which skews the garbage estimate. So experimental_mempurge_threshold > 0
  // is rejected with NotSupported, at DB::Open, CreateColumnFamily and
  // SetOptions().
  Status ValidateOptions(const DBOptions& db_opts,
                         const ColumnFamilyOptions& cf_opts) const override;

  // Reps own their keys only with store_keys_once; an incompatible comparator
  // still falls back to the skip list in CreateMemTableRep.
  bool OwnsKeys() const override { return options_.store_keys_once; }

 private:
  TrieRepOptions options_;
};

MemTableRepFactory* NewTrieRepFactory();
MemTableRepFactory* NewTrieRepFactory(const TrieRepOptions& options);

}  // namespace ROCKSDB_NAMESPACE
