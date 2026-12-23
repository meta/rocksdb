// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// This file contains the interface that must be implemented by any collection
// to be used as the backing store for a MemTable. Such a collection must
// satisfy the following properties:
//  (1) It does not store duplicate items.
//  (2) It uses MemTableRep::KeyComparator to compare items for iteration and
//     equality. (A rep with custom key storage keeps the same order; see
//     MemTableRep::UseCustomKeyStorage().)
//  (3) It can be accessed concurrently by multiple readers and can support
//     during reads. However, it needn't support multiple concurrent writes.
//  (4) Items are never deleted.
// The liberal use of assertions is encouraged to enforce (1).
//
// The factory will be passed an MemTableAllocator object when a new MemTableRep
// is requested.
//
// Users can implement their own memtable representations. We include these
// types built in:
//  - SkipListRep: This is the default; it is backed by a skip list.
//  - HashSkipListRep: The memtable rep that is best used for keys that are
//  structured like "prefix:suffix" where iteration within a prefix is
//  common and iteration across different prefixes is rare. It is backed by
//  a hash map where each bucket is a skip list.
//  - VectorRep: This is backed by an unordered std::vector. On iteration, the
// vector is sorted. It is intelligent about sorting; once the MarkReadOnly()
// has been called, the vector will only be sorted once. It is optimized for
// random-write-heavy workloads.
//  - HashLinkListRep: A hash map where each bucket is a linked list that
// switches to a skip list when it grows large. See NewHashLinkListRepFactory().
//  - SortedHashRep: A whole-key hash map where each bucket is a sorted linked
// list, for point-lookup-heavy workloads. See NewSortedHashRepFactory().
//
// The last four implementations are designed for situations in which
// iteration over the entire collection is rare since doing so requires all the
// keys to be copied into a sorted data structure.

#pragma once

#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>

#include "rocksdb/configurable.h"
#include "rocksdb/customizable.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Arena;
class Allocator;
class Comparator;
class LookupKey;
class SliceTransform;
class Logger;
struct DBOptions;

using KeyHandle = void*;

Slice GetLengthPrefixedSlice(const char* data);

// EXPERIMENTAL. Settings of the memtable a rep is created for (see
// MemTableRepFactory::CreateMemTableRepWithOptions()), fixed for the
// memtable's life.
struct MemTableRepOptions {
  // The memtable's paranoid_memory_checks. Lets a rep keep extra data for
  // its integrity checks only when they are on: MemTable then reads the rep
  // through its validating calls (see "Read path" in UseCustomKeyStorage()).
  bool paranoid_memory_checks = false;
  // The memtable's memtable_protection_bytes_per_key: each entry's encoded
  // value ends with this many checksum bytes, which cover the user key,
  // sequence number, type and value. MemTable verifies them at every iterator
  // position and for point-read entries whose user key matches the lookup.
  // It does not verify entries a point read or seek compares or skips inside
  // the rep, unless memtable_verify_per_key_checksum_on_seek passes a
  // validation callback; a rep without its own check of the key should verify
  // those entries in its validating calls.
  uint32_t protection_bytes_per_key = 0;
};

// EXPERIMENTAL. Settings of one iterator (see
// MemTableRep::GetIteratorWithOptions()).
struct MemTableRepIteratorOptions {
  // Seek semantics of GetDynamicPrefixIterator() instead of GetIterator().
  bool dynamic_prefix = false;
  // Set for ReadOptions::pin_data. An iterator of a rep with custom key
  // storage must then keep every key it returns valid until it is destroyed,
  // and Iterator::IsKeyPinned() must return true. A rep that rebuilds keys
  // keeps a copy of each one it returns for the iterator's lifetime (for
  // example in the arena passed to GetIteratorWithOptions()), so the
  // iterator's memory grows by about one key per positioning (each Seek*,
  // SeekTo*, Next or Prev, including re-seeks a merging iterator makes when it
  // changes direction), with no bound until the iterator is destroyed. That
  // memory is not charged to the WriteBufferManager or the block cache. Other
  // reps' keys are encoded entries, which stay valid for the memtable's
  // lifetime, so they can ignore this.
  bool pin_keys = false;
  // Set for ReadOptions::tailing: Next() must return entries inserted after
  // the iterator was positioned that sort after its position, if they were
  // inserted before that Next() call (see
  // MemTableRepFactory::IsTailingIteratorSupported()).
  bool tailing = false;
};

class MemTableRep {
 public:
  // KeyComparator provides a means to compare keys. The first operator()
  // takes two length-prefixed internal keys (a varint32 length, then the
  // internal key), such as the start of an encoded entry or a LookupKey's
  // memtable key; the second compares one such key with a decoded internal
  // key. A rep with custom key storage keeps raw internal keys (see
  // UseCustomKeyStorage()).
  class KeyComparator {
   public:
    using DecodedType = ROCKSDB_NAMESPACE::Slice;

    virtual DecodedType decode_key(const char* key) const {
      // The format of key is frozen and can be treated as a part of the API
      // contract. Refer to MemTable::Add for details.
      return GetLengthPrefixedSlice(key);
    }

    // Compare a and b. Return a negative value if a is less than b, 0 if they
    // are equal, and a positive value if a is greater than b
    virtual int operator()(const char* prefix_len_key1,
                           const char* prefix_len_key2) const = 0;

    virtual int operator()(const char* prefix_len_key,
                           const Slice& key) const = 0;

    // The user-key comparator this key comparator wraps, or nullptr if the
    // subclass does not expose one. A MemTableRep can use it to check that it
    // was given a comparator it supports (for example the default bytewise
    // comparator without user timestamps).
    virtual const Comparator* user_comparator() const { return nullptr; }

    KeyComparator() = default;
    KeyComparator(const KeyComparator&) = default;
    KeyComparator& operator=(const KeyComparator&) = default;
    KeyComparator(KeyComparator&&) = default;
    KeyComparator& operator=(KeyComparator&&) = default;
    virtual ~KeyComparator() = default;
  };

  explicit MemTableRep(Allocator* allocator) : allocator_(allocator) {}

  // EXPERIMENTAL. A memtable entry split into its internal key and its encoded
  // value. Every rep can return one through Iterator::entry_view() (the
  // default decodes the encoded entry); a rep with custom key storage (see
  // UseCustomKeyStorage()) must return one, because it has no encoded entry.
  struct EntryView {
    // User key followed by the 8-byte packed sequence number and type. May
    // point into a buffer owned by the rep or one of its iterators; see
    // Iterator::IsKeyPinned() and GetWithEntryView().
    Slice internal_key;
    // varint32 value length, the value, then the entry's checksum bytes.
    // Must point at the entry's own buffer (for a rep with custom key
    // storage, the buffer from AllocateValueForKey()), not a copy: it must stay
    // valid for the rep's lifetime, because memtable values are reported as
    // pinned, and with inplace_update_support MemTable rewrites the value in
    // place through it.
    const char* encoded_value = nullptr;
  };

  // EXPERIMENTAL. For reps with custom key storage: checks an entry, for
  // example its checksum (see memtable_verify_per_key_checksum_on_seek).
  // Returns a non-OK status, such as Corruption, if the check fails.
  using EntryViewValidationCallback =
      std::function<Status(const EntryView& entry, bool allow_data_in_errors)>;

  // EXPERIMENTAL. Reps with custom key storage.
  //
  // Background: by default MemTable gets one buffer from Allocate() for each
  // entry and writes the encoded entry into it: varint32 internal key length,
  // user key, 8-byte packed sequence number and type, varint32 value length,
  // value, checksum bytes. The rep stores a pointer to that buffer. A rep that
  // returns true here uses custom key storage: it stores the internal key in
  // its own structure, and the buffer from the allocator holds only the encoded
  // value (see EntryView). Its factory must return the same from
  // MemTableRepFactory::UseCustomKeyStorage(), which option validation reads
  // before any rep is built.
  //
  // Write path: MemTable calls AllocateValueForKey(), fills the encoded value,
  // then calls InsertKey() with the handle. It does not use insert hints
  // (memtable_insert_with_hint_prefix_extractor) for such reps, and MultiGet
  // looks keys up one at a time instead of through MultiGet() (ignoring
  // memtable_batch_lookup_optimization); results are the same.
  //
  // Read path: point reads call GetWithEntryView(); scans and checksum checks
  // call Iterator::entry_view(). With integrity checks on, MemTable calls the
  // validating forms instead:
  //  - paranoid_memory_checks: GetWithEntryViewAndValidate() for point reads,
  //    Iterator::SeekWithEntryViewAndValidate() for seeks, and
  //    SeekToFirstAndValidate(), SeekToLastAndValidate(), NextAndValidate()
  //    and PrevAndValidate() for scans.
  //  - memtable_verify_per_key_checksum_on_seek alone: only the first two.
  // The defaults of GetWithEntryViewAndValidate(),
  // SeekWithEntryViewAndValidate(), NextAndValidate() and PrevAndValidate()
  // fail those reads with NotSupported, so a rep cannot skip checks the user
  // asked for. The defaults of SeekToFirstAndValidate() and
  // SeekToLastAndValidate() position the iterator without checking, because
  // the skip list, which validates seeks, Next() and Prev() but has no such
  // overrides, must keep working with paranoid_memory_checks. MemTable
  // never reads Iterator::key() or calls Contains() on such a rep, so key()
  // may return any non-null pointer that stays valid while the iterator is at
  // its position. MemTable may call entry_view() more than once per position
  // (for example for the key, the value and the checksum), so a rep that
  // rebuilds keys should do it when the iterator moves, not in entry_view().
  // Iterator::Seek(internal_key, memtable_key) gets the raw internal key;
  // memtable_key is the length-prefixed key from LookupKey, or nullptr.
  // GetWithEntryView() callbacks, and the work a reader does while a rep
  // iterator stays positioned, can block (for example a blob fetch for a
  // merge base, a user merge operator, or a read callback that takes a mutex),
  // so a rep should not hold a lock that writers need across a callback or
  // while an iterator is positioned (a user iterator can stay positioned for
  // as long as the application keeps it).
  //
  // Ordering: a rep with custom key storage must keep entries in the order
  // MemTable::KeyComparator gives encoded entries: user key ascending by
  // user_comparator(), then sequence number descending (newest first); the
  // type does not take part. Readers depend on it; for example, a point read
  // takes the newest visible version first and, unless it is a merge operand,
  // stops there. KeyComparator::operator() needs at least one length-prefixed
  // key, which a rep that keeps raw keys does not have. Such a rep can instead
  // call KeyComparator::user_comparator() at creation to check that the
  // comparator matches the order it uses (for example, the bytewise comparator
  // without timestamps).
  //
  // Limits: reps with custom key storage take inserts from one writer at a
  // time, because AllocateValueForKey() lets the rep hold the pending key in
  // one per-rep buffer until the matching Insert*() (see
  // AllocateValueForKey()); concurrent writers would overwrite each other's
  // pending key, so such a factory must return false from
  // IsInsertConcurrentlySupported() (option validation fails otherwise), and
  // DB::Open then rejects allow_concurrent_memtable_write = true. These
  // settings are rejected with Status::NotSupported when the factory returns
  // true from UseCustomKeyStorage(): MemPurge (experimental_mempurge_threshold
  // > 0). The check runs in DB::Open(), CreateColumnFamily(), SetOptions(), the
  // read-only, secondary and follower opens, RepairDB() and
  // experimental::UpdateManifestForFilesState(); the last five do not insert
  // concurrently, so they accept allow_concurrent_memtable_write.
  // MemTable creates iterators with GetIteratorWithOptions(), so a rep whose
  // keys are not pinned must override it to honor pin_keys, and a rep whose
  // Next() can miss later inserts must honor tailing or have its factory
  // return false from MemTableRepFactory::IsTailingIteratorSupported().
  //
  // Memory: only memory from allocator_ is charged to the WriteBufferManager
  // (and, through it, to the block cache). A rep with custom key storage should
  // allocate its key storage from allocator_. Memory it allocates elsewhere is
  // reported only through ApproximateMemoryUsage(), which counts in the
  // memtable's memory usage (its flush trigger, memtable history trimming and
  // size properties) but is not charged to the WriteBufferManager.
  // ApproximateMemoryUsage() should not include memory from allocator_, which
  // MemTable already counts.
  //
  // Write-time protection: on insert, the protection info from
  // WriteOptions::protection_bytes_per_key is checked against the caller's key
  // and the value bytes the memtable copies, not against the key and
  // sequence/type the rep stores; in-place updates check it against the rep's
  // stored key and sequence/type. The per-entry checksum
  // (memtable_protection_bytes_per_key) is computed from the caller's data and
  // verified against the rep's stored key on read, so an insert does not
  // detect corruption of the rep's copy; scans and point reads of the matching
  // key do, when memtable_protection_bytes_per_key > 0 (see
  // MemTableRepOptions::protection_bytes_per_key for the entries a lookup
  // only compares).
  virtual bool UseCustomKeyStorage() const { return false; }

  // EXPERIMENTAL. For reps with custom key storage: takes the entry's key (user
  // key and packed sequence number and type) and returns a handle plus a buffer
  // of encoded_value_len bytes for the encoded value (see EntryView), which the
  // caller fills before passing the handle to an Insert*() call. At most one
  // allocated handle may be pending insertion at a time: MemTable calls
  // Insert*() right after AllocateValueForKey() (or abandons the handle, see
  // below), so the rep may keep the key in a per-rep buffer until then. The
  // returned KeyHandle is opaque to MemTable. user_key is the caller's buffer
  // and is valid only until the matching Insert*() returns, so the rep must
  // copy it. A handle may never reach Insert*() (MemTable::Add returns early
  // when the write's protection check fails); the rep must not expose an entry
  // for it, and the next AllocateValueForKey() replaces it.
  // With a user comparator that has timestamps (timestamp_size() > 0), the
  // rep also sets *stored_timestamp to where it keeps the key's timestamp (the
  // last timestamp_size() bytes of user_key), which must stay valid and
  // unchanged for the rep's lifetime: MemTable points at it to track its
  // newest timestamp. Otherwise it sets *stored_timestamp to nullptr.
  virtual KeyHandle AllocateValueForKey(const Slice& /*user_key*/,
                                        uint64_t /*packed_seq_type*/,
                                        size_t /*encoded_value_len*/,
                                        char** /*encoded_value_buf*/,
                                        const char** /*stored_timestamp*/) {
    assert(false);
    return nullptr;
  }

  // Allocate a buf of len size for storing key. The idea is that a
  // specific memtable representation knows its underlying data structure
  // better. By allowing it to allocate memory, it can possibly put
  // correlated stuff in consecutive memory area to make processor
  // prefetching more efficient.
  virtual KeyHandle Allocate(const size_t len, char** buf);

  // Insert key into the collection. The handle comes from Allocate(), into
  // whose buffer the caller packs key and value, or, for a rep with custom key
  // storage, from AllocateValueForKey() (see UseCustomKeyStorage()).
  // REQUIRES: nothing that compares equal to key is currently in the
  // collection, and no concurrent modifications to the table in progress
  virtual void Insert(KeyHandle handle) = 0;

  // Same as ::Insert
  // Returns false if MemTableRepFactory::CanHandleDuplicatedKey() is true and
  // the <key, seq> already exists.
  virtual bool InsertKey(KeyHandle handle) {
    Insert(handle);
    return true;
  }

  // Same as Insert(), but in additional pass a hint to insert location for
  // the key. If hint points to nullptr, a new hint will be populated.
  // otherwise the hint will be updated to reflect the last insert location.
  //
  // Currently only skip-list based memtable implement the interface. Other
  // implementations will fallback to Insert() by default.
  virtual void InsertWithHint(KeyHandle handle, void** /*hint*/) {
    // Ignore the hint by default.
    Insert(handle);
  }

  // Same as ::InsertWithHint
  // Returns false if MemTableRepFactory::CanHandleDuplicatedKey() is true and
  // the <key, seq> already exists.
  virtual bool InsertKeyWithHint(KeyHandle handle, void** hint) {
    InsertWithHint(handle, hint);
    return true;
  }

  // Same as ::InsertWithHint, but allow concurrent write
  //
  // If hint points to nullptr, a new hint will be allocated on heap, otherwise
  // the hint will be updated to reflect the last insert location. The hint is
  // owned by the caller and it is the caller's responsibility to delete the
  // hint later.
  //
  // Currently only skip-list based memtable implement the interface. Other
  // implementations will fallback to InsertConcurrently() by default.
  virtual void InsertWithHintConcurrently(KeyHandle handle, void** /*hint*/) {
    // Ignore the hint by default.
    InsertConcurrently(handle);
  }

  // Same as ::InsertWithHintConcurrently
  // Returns false if MemTableRepFactory::CanHandleDuplicatedKey() is true and
  // the <key, seq> already exists.
  virtual bool InsertKeyWithHintConcurrently(KeyHandle handle, void** hint) {
    InsertWithHintConcurrently(handle, hint);
    return true;
  }

  // Like Insert(handle), but may be called concurrent with other calls
  // to InsertConcurrently for other handles.
  //
  // Returns false if MemTableRepFactory::CanHandleDuplicatedKey() is true and
  // the <key, seq> already exists.
  virtual void InsertConcurrently(KeyHandle handle);

  // Same as ::InsertConcurrently
  // Returns false if MemTableRepFactory::CanHandleDuplicatedKey() is true and
  // the <key, seq> already exists.
  virtual bool InsertKeyConcurrently(KeyHandle handle) {
    InsertConcurrently(handle);
    return true;
  }

  // Only used after concurrent memtable inserts.
  // This function will be called by each writer after all writes are done
  // through InsertConcurrently().
  // This is used by VectorRep to do batched writes for concurrent inserts.
  virtual void BatchPostProcess() {}

  // Returns true iff an entry that compares equal to key is in the collection.
  virtual bool Contains(const char* key) const = 0;

  // Notify this table rep that it will no longer be added to. By default,
  // does nothing.  After MarkReadOnly() is called, this table rep will
  // not be written to (ie No more calls to Allocate(), Insert(),
  // or any writes done directly to entries accessed through the iterator.)
  virtual void MarkReadOnly() {}

  // Notify this table rep that it has been flushed to stable storage.
  // By default, does nothing.
  //
  // Invariant: MarkReadOnly() is called, before MarkFlushed().
  // Note that this method if overridden, should not run for an extended period
  // of time. Otherwise, RocksDB may be blocked.
  virtual void MarkFlushed() {}

  // Look up key from the mem table, since the first key in the mem table whose
  // user_key matches the one given k, call the function callback_func(), with
  // callback_args directly forwarded as the first parameter, and the mem table
  // key as the second parameter. If the return value is false, then terminates.
  // Otherwise, go through the next key.
  //
  // It's safe for Get() to terminate after having finished all the potential
  // key for the k.user_key(), or not.
  //
  // Default:
  // Get() function with a default value of dynamically construct an iterator,
  // seek and call the call back function.
  virtual void Get(const LookupKey& k, void* callback_args,
                   bool (*callback_func)(void* arg, const char* entry));

  // EXPERIMENTAL. For reps with custom key storage: like Get(), passing each
  // entry as an EntryView whose internal_key is valid only during the callback.
  // The default implementation iterates through Iterator::entry_view(); a rep
  // may override it with a faster path.
  virtual void GetWithEntryView(const LookupKey& k, void* callback_args,
                                bool (*callback_func)(void* arg,
                                                      const EntryView& entry));

  // EXPERIMENTAL. For reps with custom key storage: GetWithEntryView() with
  // integrity validations, as GetAndValidate() is for Get(). MemTable calls it
  // when paranoid_memory_checks or memtable_verify_per_key_checksum_on_seek is
  // set, and fails the read on a non-OK status. With detect_key_out_of_order,
  // the rep makes the checks it can on the entries it visits; a non-null
  // key_validation_callback must be called on each entry the lookup visits,
  // including one it only compares and moves past. Returns Corruption if a
  // corruption is found.
  virtual Status GetWithEntryViewAndValidate(
      const LookupKey& /* k */, void* /* callback_args */,
      bool (* /* callback_func */)(void* arg, const EntryView& entry),
      bool /* allow_data_in_errors */, bool /* detect_key_out_of_order */,
      const EntryViewValidationCallback& /* key_validation_callback */) {
    return Status::NotSupported(
        "GetWithEntryViewAndValidate() not implemented.");
  }

  // Same as Get() but performs data integrity validation.
  virtual Status GetAndValidate(
      const LookupKey& /* k */, void* /* callback_args */,
      bool (* /* callback_func */)(void* arg, const char* entry),
      bool /* allow_data_in_error */, bool /* detect_key_out_of_order */,
      const std::function<Status(const char*, bool)>&
      /* key_validation_callback */) {
    return Status::NotSupported("GetAndValidate() not implemented.");
  }

  // Batch lookup of multiple sorted keys. For each key, finds the first
  // matching entry and calls callback_func with callback_args[i] and the
  // entry. Continues calling for subsequent entries until callback_func
  // returns false.
  //
  // Keys must be memtable-encoded and in non-decreasing order. Implementations
  // may exploit the sorted key order for more efficient lookups.
  //
  // When detect_key_out_of_order is true, validates key ordering during
  // traversal and returns Corruption if out-of-order keys are found.
  // When key_validation_callback is non-null, calls it on each visited node.
  //
  // Default implementation calls Get() per key via an iterator.
  virtual Status MultiGet(
      size_t num_keys, const char* const* keys, void** callback_args,
      bool (*callback_func)(void* arg, const char* entry),
      bool allow_data_in_errors = false, bool detect_key_out_of_order = false,
      const std::function<Status(const char*, bool)>& key_validation_callback =
          nullptr);

  virtual uint64_t ApproximateNumEntries(const Slice& /*start_ikey*/,
                                         const Slice& /*end_key*/) {
    return 0;
  }

  // Returns a vector of unique random memtable entries of approximate
  // size 'target_sample_size' (this size is not strictly enforced).
  virtual void UniqueRandomSample(const uint64_t num_entries,
                                  const uint64_t target_sample_size,
                                  std::unordered_set<const char*>* entries) {
    (void)num_entries;
    (void)target_sample_size;
    (void)entries;
    assert(false);
  }

  // Report an approximation of how much memory has been used other than memory
  // that was allocated through the allocator.  Safe to call from any thread.
  virtual size_t ApproximateMemoryUsage() = 0;

  virtual ~MemTableRep() = default;

  // Iteration over the contents of a skip collection
  class Iterator {
   public:
    // Initialize an iterator over the specified collection.
    // The returned iterator is not valid.
    // explicit Iterator(const MemTableRep* collection);
    virtual ~Iterator() = default;

    // Returns true iff the iterator is positioned at a valid node.
    virtual bool Valid() const = 0;

    // Returns the key at the current position.
    // REQUIRES: Valid()
    virtual const char* key() const = 0;

    // EXPERIMENTAL. Returns the entry at the current position. The default
    // decodes key() as an encoded entry; reps with custom key storage override
    // it.
    // REQUIRES: Valid()
    virtual EntryView entry_view() const;

    // EXPERIMENTAL. Whether entry_view().internal_key stays valid after the
    // iterator moves (otherwise only until the next positioning call).
    // Defaults to false, the safe answer for a rep with custom key storage that
    // rebuilds keys on each move; MemTable asks only reps with custom key
    // storage, so other reps are unaffected. If false, the memtable's iterator
    // reports its keys as not pinned, so DBIter copies the key. Must be true
    // for an iterator of a rep with custom key storage created with
    // MemTableRepIteratorOptions::pin_keys.
    virtual bool IsKeyPinned() const { return false; }

    // Advances to the next position.
    // REQUIRES: Valid()
    virtual void Next() = 0;

    // Advances to the next position and performs integrity validations on the
    // skip list. Iterator becomes invalid and Corruption is returned if a
    // corruption is found.
    // REQUIRES: Valid()
    virtual Status NextAndValidate(bool /* allow_data_in_errors */) {
      return Status::NotSupported("NextAndValidate() not implemented.");
    }

    // Advances to the previous position.
    // REQUIRES: Valid()
    virtual void Prev() = 0;

    // Advances to the previous position and performs integrity validations on
    // the skip list. Iterator becomes invalid and Corruption is returned if a
    // corruption is found.
    // REQUIRES: Valid()
    virtual Status PrevAndValidate(bool /* allow_data_in_errors */) {
      return Status::NotSupported("PrevAndValidate() not implemented.");
    }

    // Advance to the first entry with a key >= target
    virtual void Seek(const Slice& internal_key, const char* memtable_key) = 0;

    // Seek and perform integrity validations on the skip list.
    // Iterator becomes invalid and Corruption is returned if a
    // corruption is found.
    virtual Status SeekAndValidate(
        const Slice& /* internal_key */, const char* /* memtable_key */,
        bool /* allow_data_in_errors */, bool /* detect_key_out_of_order */,
        const std::function<Status(const char*, bool)>&
        /* key_validation_callback */) {
      return Status::NotSupported("SeekAndValidate() not implemented.");
    }

    // EXPERIMENTAL. For reps with custom key storage: SeekAndValidate(), with
    // key_validation_callback taking an EntryView, because such a rep has no
    // encoded entries.
    virtual Status SeekWithEntryViewAndValidate(
        const Slice& /* internal_key */, const char* /* memtable_key */,
        bool /* allow_data_in_errors */, bool /* detect_key_out_of_order */,
        const EntryViewValidationCallback& /* key_validation_callback */) {
      return Status::NotSupported(
          "SeekWithEntryViewAndValidate() not implemented.");
    }

    // retreat to the first entry with a key <= target
    virtual void SeekForPrev(const Slice& internal_key,
                             const char* memtable_key) = 0;

    virtual void RandomSeek() {}

    // Position at the first entry in collection.
    // Final state of iterator is Valid() iff collection is not empty.
    virtual void SeekToFirst() = 0;

    // Position at the last entry in collection.
    // Final state of iterator is Valid() iff collection is not empty.
    virtual void SeekToLast() = 0;

    // SeekToFirst() and SeekToLast() with the integrity validations the rep
    // can make on the entry it lands on (MemTable calls them when
    // paranoid_memory_checks is set). Iterator becomes invalid and Corruption
    // is returned if a corruption is found. The defaults make none.
    virtual Status SeekToFirstAndValidate(bool /* allow_data_in_errors */) {
      SeekToFirst();
      return Status::OK();
    }
    virtual Status SeekToLastAndValidate(bool /* allow_data_in_errors */) {
      SeekToLast();
      return Status::OK();
    }
  };

  // Return an iterator over the keys in this representation.
  // arena: If not null, the arena needs to be used to allocate the Iterator.
  //        When destroying the iterator, the caller will not call "delete"
  //        but Iterator::~Iterator() directly. The destructor needs to destroy
  //        all the states but those allocated in arena.
  virtual Iterator* GetIterator(Arena* arena = nullptr) = 0;

  // Return an iterator that has a special Seek semantics. The result of
  // a Seek might only include keys with the same prefix as the target key.
  // arena: If not null, the arena is used to allocate the Iterator.
  //        When destroying the iterator, the caller will not call "delete"
  //        but Iterator::~Iterator() directly. The destructor needs to destroy
  //        all the states but those allocated in arena.
  virtual Iterator* GetDynamicPrefixIterator(Arena* arena = nullptr) {
    return GetIterator(arena);
  }

  // EXPERIMENTAL. Returns an iterator with the given settings; arena is as for
  // GetIterator(). MemTable::NewIterator() (reads and flushes) creates its
  // iterators over point entries with this. MemTable's own short scans
  // (in-place updates, counting successive merges, and the default
  // GetWithEntryView()) still call GetDynamicPrefixIterator(). The default
  // ignores pin_keys and tailing, which is correct for a rep without custom
  // key storage whose Next() returns later inserts (or whose factory returns
  // false from IsTailingIteratorSupported()); a rep with custom key storage
  // whose keys are not pinned must override it.
  virtual Iterator* GetIteratorWithOptions(
      Arena* arena, const MemTableRepIteratorOptions& options) {
    return options.dynamic_prefix ? GetDynamicPrefixIterator(arena)
                                  : GetIterator(arena);
  }

  // Return true if the current MemTableRep supports merge operator.
  // Default: true
  virtual bool IsMergeOperatorSupported() const { return true; }

  // Return true if the current MemTableRep supports snapshot
  // Default: true
  virtual bool IsSnapshotSupported() const { return true; }

 protected:
  // When *key is an internal key concatenated with the value, returns the
  // user key.
  virtual Slice UserKey(const char* key) const;

  Allocator* allocator_;
};

// This is the base class for all factories that are used by RocksDB to create
// new MemTableRep objects
class MemTableRepFactory : public Customizable {
 public:
  ~MemTableRepFactory() override = default;

  static const char* Type() { return "MemTableRepFactory"; }
  static Status CreateFromString(const ConfigOptions& config_options,
                                 const std::string& id,
                                 std::unique_ptr<MemTableRepFactory>* factory);
  static Status CreateFromString(const ConfigOptions& config_options,
                                 const std::string& id,
                                 std::shared_ptr<MemTableRepFactory>* factory);

  virtual MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&,
                                         Allocator*, const SliceTransform*,
                                         Logger* logger) = 0;
  virtual MemTableRep* CreateMemTableRep(
      const MemTableRep::KeyComparator& key_cmp, Allocator* allocator,
      const SliceTransform* slice_transform, Logger* logger,
      uint32_t /* column_family_id */) {
    return CreateMemTableRep(key_cmp, allocator, slice_transform, logger);
  }
  // EXPERIMENTAL. What MemTable calls to create its rep: CreateMemTableRep()
  // with the memtable's settings (see MemTableRepOptions). A separate name, not
  // an overload, so factories that override CreateMemTableRep() do not hide
  // it.
  virtual MemTableRep* CreateMemTableRepWithOptions(
      const MemTableRep::KeyComparator& key_cmp, Allocator* allocator,
      const SliceTransform* slice_transform, Logger* logger,
      uint32_t column_family_id, const MemTableRepOptions& /* rep_options */) {
    return CreateMemTableRep(key_cmp, allocator, slice_transform, logger,
                             column_family_id);
  }

  const char* Name() const override = 0;

  // ValidateOptions() (from Configurable) is called for each column family
  // using this factory by DB::Open(), CreateColumnFamily(), SetOptions(),
  // SetDBOptions(), the read-only, secondary and follower opens, RepairDB()
  // and experimental::UpdateManifestForFilesState(), possibly with the DB
  // mutex held. Implementations must be fast
  // and must not call back into the DB.

  // Return true if the current MemTableRep supports concurrent inserts
  // Default: false
  virtual bool IsInsertConcurrentlySupported() const { return false; }

  // EXPERIMENTAL. Return true if reps created by this factory store entry keys
  // in their own structure rather than in the encoded entry (see
  // MemTableRep::UseCustomKeyStorage()). Every rep the factory creates must
  // return the same from MemTableRep::UseCustomKeyStorage(). Option validation
  // reads this to reject the settings listed under Limits in
  // MemTableRep::UseCustomKeyStorage().
  // Default: false
  virtual bool UseCustomKeyStorage() const { return false; }

  // Return true if the current MemTableRep supports detecting duplicate
  // <key,seq> at insertion time. If true, then MemTableRep::Insert* returns
  // false when if the <key,seq> already exists.
  // Default: false
  virtual bool CanHandleDuplicatedKey() const { return false; }

  // Return true if iterators over the current MemTableRep observe entries
  // inserted after the iterator was created: every iterator's Seek*() and
  // SeekTo*() calls, and also Next() for an iterator created with
  // MemTableRepIteratorOptions::tailing, as tailing iterators
  // (ReadOptions::tailing) require. If false, creating a tailing iterator on a
  // column family using this factory fails with Status::NotSupported, and
  // Iterator::Refresh() always rebuilds its memtable iterators.
  // Default: true
  virtual bool IsTailingIteratorSupported() const { return true; }
};

// This uses a skip list to store keys. It is the default.
//
// Parameters:
//   lookahead: If non-zero, each iterator's seek operation will start the
//     search from the previously visited record (doing at most 'lookahead'
//     steps). This is an optimization for the access pattern including many
//     seeks with consecutive keys.
class SkipListFactory : public MemTableRepFactory {
 public:
  explicit SkipListFactory(size_t lookahead = 0);

  // Methods for Configurable/Customizable class overrides
  static const char* kClassName() { return "SkipListFactory"; }
  static const char* kNickName() { return "skip_list"; }
  const char* Name() const override { return kClassName(); }
  const char* NickName() const override { return kNickName(); }
  std::string GetId() const override;

  // Methods for MemTableRepFactory class overrides
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&, Allocator*,
                                 const SliceTransform*,
                                 Logger* logger) override;

  bool IsInsertConcurrentlySupported() const override { return true; }

  bool CanHandleDuplicatedKey() const override { return true; }

 private:
  size_t lookahead_;
};

// This creates MemTableReps that are backed by an std::vector. On iteration,
// the vector is sorted. This is useful for workloads where iteration is very
// rare and writes are generally not issued after reads begin.
//
// Concurrent inserts are supported by buffering writes in thread-local vectors
// for each write batch. To optimize performance for concurrent inserts, it is
// recommended to perform batched writes, and enable unordered_write (refer to
// the option comment for its impact on read consistency).
//
// Parameters:
//   count: Passed to the constructor of the underlying std::vector of each
//     VectorRep. On initialization, the underlying array will be at least count
//     bytes reserved for usage.
class VectorRepFactory : public MemTableRepFactory {
  size_t count_;

 public:
  explicit VectorRepFactory(size_t count = 0);

  // Methods for Configurable/Customizable class overrides
  static const char* kClassName() { return "VectorRepFactory"; }
  static const char* kNickName() { return "vector"; }
  const char* Name() const override { return kClassName(); }
  const char* NickName() const override { return kNickName(); }

  // Methods for MemTableRepFactory class overrides
  using MemTableRepFactory::CreateMemTableRep;
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator&, Allocator*,
                                 const SliceTransform*,
                                 Logger* logger) override;

  bool IsInsertConcurrentlySupported() const override { return true; }
};

// This class contains a fixed array of buckets, each
// pointing to a skiplist (null if the bucket is empty).
// bucket_count: number of fixed array buckets
// skiplist_height: the max height of the skiplist. Values outside [1, 32]
//                  are replaced by the nearest value in that range.
// skiplist_branching_factor: probabilistic size ratio between adjacent
//                            link lists in the skiplist. Values outside
//                            [2, 65535] are replaced by the nearest value
//                            in that range.
MemTableRepFactory* NewHashSkipListRepFactory(
    size_t bucket_count = 1000000, int32_t skiplist_height = 4,
    int32_t skiplist_branching_factor = 4);

// The factory is to create memtables based on a hash table:
// it contains a fixed array of buckets, each pointing to either a linked list
// or a skip list if number of entries inside the bucket exceeds
// threshold_use_skiplist.
// @bucket_count: number of fixed array buckets
// @huge_page_tlb_size: if <=0, allocate the hash table bytes from malloc.
//                      Otherwise from huge page TLB. The user needs to reserve
//                      huge pages for it to be allocated, like:
//                          sysctl -w vm.nr_hugepages=20
//                      See linux doc Documentation/vm/hugetlbpage.txt
// @bucket_entries_logging_threshold: if number of entries in one bucket
//                                    exceeds this number, log about it.
// @if_log_bucket_dist_when_flash: if true, log distribution of number of
//                                 entries when flushing.
// @threshold_use_skiplist: a bucket switches to skip list if number of
//                          entries exceed this parameter.
MemTableRepFactory* NewHashLinkListRepFactory(
    size_t bucket_count = 50000, size_t huge_page_tlb_size = 0,
    int bucket_entries_logging_threshold = 4096,
    bool if_log_bucket_dist_when_flash = true,
    uint32_t threshold_use_skiplist = 256);

// Creates a memtable for point-lookup-heavy workloads: a fixed array of
// bucket_count buckets keyed by a hash of the whole user key, each holding a
// linked list kept in internal-key order. Get and MultiGet hash to one bucket
// and walk its list; inserts to different buckets proceed concurrently. The
// WAL and SST formats are unchanged. Also available as "sorted_hash:<count>".
//
// Sizing: chains never resize, and point reads and inserts slow down as they
// grow, so bucket_count must scale with write_buffer_size. Benchmarks with
// ~130-byte entries favored about one bucket per KiB of write_buffer_size; for
// example, 4096 buckets with a 64 MiB write buffer was several times slower
// than the skip list. The bucket array takes 16 bytes per bucket from each
// memtable's arena, and must be smaller than write_buffer_size.
//
// Iteration: creating an iterator after any write collects and sorts every
// entry (O(n log n)), and the iterator sees a fixed view of the memtable as of
// its creation; Iterator::Refresh() rebuilds it. Workloads that create many
// iterators while writing should use the skip list.
//
// Memory: memtable usage includes one sorted view (a pointer per entry) whether
// or not it has been built. Older views held by live iterators are not
// counted, and no view memory is charged to the WriteBufferManager.
//
// Column families using this factory fail to open, or to apply SetOptions,
// with:
//  - user-defined timestamps, or a comparator under which keys with
//    different bytes can compare equal;
//  - paranoid_memory_checks or memtable_verify_per_key_checksum_on_seek;
//  - inplace_update_support or max_successive_merges > 0;
//  - bucket_count == 0, or a bucket array at least as large as
//    write_buffer_size.
// Tailing iterators (ReadOptions::tailing) fail with Status::NotSupported.
MemTableRepFactory* NewSortedHashRepFactory(size_t bucket_count);

}  // namespace ROCKSDB_NAMESPACE
