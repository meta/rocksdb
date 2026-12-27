//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cache/sharded_cache.h"
#include "port/lang.h"
#include "port/likely.h"
#include "port/mmap.h"
#include "port/port.h"
#include "rocksdb/utilities/options_type.h"
#include "table/unique_id_impl.h"
#include "util/autovector.h"
#include "util/distributed_mutex.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {
class S3FifoGhostIndexTest;
namespace s3fifo_cache {

class S3FifoHelperRegistry;

// S3FifoCache: an opt-in block cache with S3-FIFO eviction (Yang et al., "FIFO
// Queues are All You Need for Cache Eviction", SOSP '23).
//
// Classes. S3FifoCache is the public Cache: as ShardedCache<S3FifoCacheShard>
// it hashes the key, picks a shard from the upper hash bits and forwards the
// call, keeping almost no state of its own. S3FifoCacheShard is one independent
// small cache (its table, queues, mutex and slot reclamation); all the logic is
// there. S3FifoHandle is one entry, stored in one 42-byte slot of its shard's
// table (three slots per 128-byte group); a Cache::Handle* points to it.
//
// Eviction: each shard has two queues of entries, probation and resident, and
// a ghost queue of recently evicted key hashes; see the policy overview at
// S3FifoCacheShard. A Lookup only increments the entry's freq and
// never moves it.
//
// Locking: Lookup, Ref and a Release that neither erases nor frees take no
// lock, and neither do the usage and occupancy getters. Insert, Erase,
// eviction, SetCapacity and the bulk operations take the shard mutex. A pin
// or unpin of a probation entry is counted in one of three places (the table
// under "Pinned probation tracking" in S3FifoCacheShard): a lock-free one in
// the calling thread's ReaderSlot, or, for a thread with no ReaderSlot (see
// kReaderSlotsPerChunk), in a shard-wide pair of atomics (slotless_pinned_),
// still without the mutex; one under the mutex (an erasing or freeing
// Release, Erase or overwrite of a pinned entry, an insert with a handle by a
// thread with no ReaderSlot) in locked counters.
//
// Shard size. A shard is one independent cache with its own mutex, slot
// table and queues; a key's hash picks its shard. Each shard should be
// neither too small nor too large:
// - Too small: one large block, such as an unpartitioned index or filter
//   block (hundreds of KiB), takes a big share of a small shard and pushes
//   the rest of the shard out; larger shards keep such blocks cached far more
//   often and run faster. So a shard is at least kMinShardSize (4 MiB).
// - Too large: slot indexes are 16 bits, so a shard holds at most 65,532
//   homes (a home is a hash bucket; see Table at S3FifoCacheShard), about
//   39K entries at the 3/5 load factor. A shard larger than
//   39K x its average entry fills its table before its capacity and then
//   also has occupancy eviction (see Reservation at S3FifoCacheShard),
//   leaving capacity unused. So a shard is at most kMaxShardSize (128 MiB,
//   which fits 4 KiB average entries).
// Left at -1, num_shard_bits keeps every shard within [4 MiB, 128 MiB] (a cache
// under 8 MiB is one shard): up to 64 shards while that keeps shards >= 4 MiB,
// and more than 64 when needed to keep them <= 128 MiB (32 MiB -> 8 shards,
// 256 MiB -> 64, 4 GiB -> 64, 16 GiB -> 128, 64 GiB -> 512), but at most 12
// bits (kMaxDefaultShardBits, 4096 shards): a cache above 512 GiB gets shards
// above 128 MiB.
// Set num_shard_bits explicitly when the average entry is far from 4 KiB:
// smaller entries need more shards (e.g. 512-byte blocks: at most about
// 19 MiB per shard), much larger ones may use fewer. Fewer shards put more
// inserts behind each mutex; with many more threads than CPUs and misses
// served from memory, that raises tail latency.
//
// Where entries live: most entries are in a slot of their shard's table and
// in one of the shard's two queues. Three kinds are outside the queues:
// - an entry set aside because it stayed pinned: still in the table, on the
//   aside list, a list of pinned entries removed from their queue so
//   eviction stops re-walking them (see aside_slot_);
// - a standalone entry (from CreateStandalone, or for an entry the table
//   cannot hold, see S3FifoCache): outside the table, freed on its last
//   Release;
// - an entry erased or overwritten while pinned (detached): in neither the
//   table nor a queue, freed on its last Release.
//
// Slot reuse: a lock-free Lookup may still read a slot whose entry was
// removed, so the slot is reused only after epoch reclamation. See
// S3FifoCacheShard for the policy, the table, reclamation and the aside list.
//
// Where to read next:
// - S3FifoHandle (below): one entry, its states and the slot layout.
// - S3FifoCacheShard: the eviction policy and the ghost queue, the table,
//   its growth, capacity and reservation, and the aside list (aside_slot_).
// - "Epoch-based reclamation" in S3FifoCacheShard: when a slot is reused.
// - S3FifoCache: the entries the table cannot hold and the admission rules.
// - ThreadReader in s3fifo_cache.cc: per-thread reader state.

// S3FifoHandle: one entry, in one slot of its shard's table. It can be in
// these states:
// 1. Referenced externally AND in the slot table.
//    The entry stays in its queue. A probation scan that meets it moves it
//    to the probation tail so later scans do not re-walk it; resident
//    rotates under pressure (see EvictToFit). In a mostly pinned shard
//    the scan sets it aside instead, until it is unpinned (see aside_slot_).
//    (refs >= 1 && InCache())
// 2. Not referenced externally AND in the slot table.
//    In one of the queues, or still on the aside list until an eviction
//    returns it to its queue; evictable once in a queue.
//    (refs == 0 && InCache())
// 3. Referenced externally AND not in the slot table.
//    The entry is in neither queue nor the slot table. It is freed
//    when refs drops to 0.
//    (refs >= 1 && !InCache())
// While refs > 0, public properties like value and helper must not change.
//
// Lookup, Ref and most Releases run without the shard lock, so refs and the two
// membership bits share one atomic word (state). The bits change only
// under the shard lock, in the same atomic operation that checks refs, so
// every lock-free 0 <-> 1 ref change sees, in its own CAS snapshot, the
// queue it must be credited to. Eviction claims an entry with a CAS that
// requires refs == 0 and clears state to 0, so no Lookup can pin it afterwards.
// Promotion uses the same refs == 0 CAS but clears only kInProbation: a Lookup
// may pin the entry right after, and its CAS snapshot then shows a resident
// entry, so nothing is credited to probation.
//
// Layout. A slot is 42 bytes, three to a 128-byte group (S3FifoSlotGroup), so
// the table costs 128/3 bytes per slot, about 71 bytes per entry at its 3/5
// load factor. No member is aligned to more than 2 bytes, so the slots pack
// without padding; the value and charge are byte arrays accessed with memcpy.
// - What a chain step reads (key, head, chain_next) and the state a hit
//   takes its ref on are bytes 0-21, first in the slot, so they never cross
//   a 64-byte line at any of the three group positions (the slot at group
//   position 1 starts at byte 42 and its bytes 0-21 end at byte 63). For a
//   16-byte key, KeyMatches reads flags only after the hash matches, so a
//   miss stays on that line. A hit also reads flags, reads and writes freq
//   and reads the value (and the charge, on a probation pin): for the slot at
//   group position 1 those are on the group's second line.
// - The 2-byte atomics sit at even offsets, and every slot starts at an even
//   offset, so none straddles a line.
// - freq and aside each keep a byte of their own: Lookup writes freq with a
//   plain store, which would clobber anything else sharing its byte, and
//   aside is read lock-free by Release, so it cannot share the non-atomic
//   flags byte.
// - The helper is an index into the cache's S3FifoHelperRegistry, the charge
//   32 bits, and slot indexes 16 bits (so a shard holds at most 65532 homes,
//   see S3FifoCacheShard::kMaxLength). An entry the slot cannot describe (a
//   charge above UINT32_MAX, or one of the 256th and later distinct helpers) is
//   slotless, one of the entries the table cannot hold (see S3FifoCache). A
//   standalone entry is an S3FifoStandaloneHandle, which keeps the full helper
//   pointer and charge.
struct S3FifoHandle : public Cache::Handle {
  // A key of length 16 (every block cache key) is stored as its bijective
  // 128-bit hash, as in HyperClockCache: exact, and reversible with the
  // shard's seed. Any other key is stored as [0] = its 64-bit hash and
  // [1] = a HeapKey copy of its bytes (kHeapKey). Read through GetHash.
  char key_data[16];

  // External refs (the cache itself is not counted) in the low 14 bits, plus
  // kInCache and kInProbation. kInProbation must stay in this word: Lookup and
  // Release read it in the same atomic value as their 0 <-> 1 ref change,
  // and promotion clears it in the same CAS that checks refs.
  std::atomic<uint16_t> state{0};
  static constexpr uint16_t kRefMask = (uint16_t{1} << 14) - 1;

  // Whether this entry is referenced by the hash table.
  static constexpr uint16_t kInCache = uint16_t{1} << 14;

  // Whether this entry belongs to probation: linked in the probation queue, or
  // set aside from it (see aside_slot_). Clear for resident entries, set aside
  // or not, and for entries in neither.
  static constexpr uint16_t kInProbation = uint16_t{1} << 15;

  // First entry of the chain of home (slot index - kFirstSlot), the home whose
  // slot this is; 0 when that chain is empty (slots 0 and 1 are the queues'
  // dummy heads and never hold an entry). It belongs to that home, not to the
  // entry stored in this slot. Written under the shard lock.
  std::atomic<uint16_t> head{0};

  // Next entry in this entry's home chain, 0 at the end. Written under the
  // shard lock; left intact when the entry is unlinked, so a reader
  // standing on it can continue.
  std::atomic<uint16_t> chain_next{0};

  // Cache::ObjectPtr, through value() and set_value().
  char value_data[8];

  // Total charge (uint32_t) of an entry in a slot, through TotalCharge().
  // A standalone entry keeps its full charge in S3FifoStandaloneHandle.
  char charge_data[4];

  // Links, as slot indices. They link the slot into one chain at a time:
  // - a queue (probation or resident) or the aside list, or the free list of
  //   unused slots: both links, written under the shard lock;
  // - a chain of retired slots waiting for reuse (see "Epoch-based
  //   reclamation" in S3FifoCacheShard): next only, written by the thread
  //   that retires the slot, without the lock.
  // 0 ends the free list and a chain of retired slots; the queues and the
  // aside list are circular through their dummy heads. kNoLink (0xFFFF)
  // means the slot is in no list.
  uint16_t next = 0;
  uint16_t prev = 0;

  // The entry's helper, as an index into the cache's S3FifoHelperRegistry
  // (shared by all shards). Unused by a standalone entry, which keeps the
  // pointer (see GetHelper).
  uint8_t helper_index = 0;

  uint8_t flags = 0;
  enum Flags : uint8_t {
    // The slot holds an entry, or one retired and not yet reclaimed.
    kOccupied = 1 << 0,
    kHeapKey = 1 << 1,
    // Not in the table: an S3FifoStandaloneHandle allocated on its own,
    // freed on its last Release.
    kStandalone = 1 << 2,
  };

  // Whether the entry is on its shard's aside list. Written under the
  // shard lock; read by a lock-free last Release, which then flags the
  // shard (see S3FifoCacheShard::aside_unpinned_).
  std::atomic<uint8_t> aside{0};

  // Saturating frequency counter, range 0..kMaxFrequency (see the policy
  // overview at S3FifoCacheShard). Incremented by Lookup only (never by Ref);
  // promotion and the resident clock read it at eviction time. Reset to 0 on
  // promotion to resident. Lock-free hits and the locked clock may race on it:
  // a Lookup that loads the count just before promotion resets it, and stores
  // it back plus one after, leaves the new resident entry at up to
  // kMaxFrequency instead of 1, which only delays its eviction by a few clock
  // visits. Closing that would take an atomic increment on every hit.
  std::atomic<uint8_t> freq{0};

  struct HeapKey {
    size_t size;
    char data[1];
  };

  // For HandleImpl concept. Only [0] is meaningful for every key.
  UniqueId64x2 GetHash() const {
    UniqueId64x2 hash;
    std::memcpy(&hash, key_data, sizeof(hash));
    return hash;
  }

  // GetHash()[0], without copying [1].
  uint64_t HashLow() const {
    uint64_t word;
    std::memcpy(&word, key_data, sizeof(word));
    return word;
  }
  void SetHash(const UniqueId64x2& hash) {
    std::memcpy(key_data, &hash, sizeof(hash));
  }

  Cache::ObjectPtr value() const {
    Cache::ObjectPtr v;
    std::memcpy(&v, value_data, sizeof(v));
    return v;
  }
  void set_value(Cache::ObjectPtr v) { std::memcpy(value_data, &v, sizeof(v)); }

  // The charge of an entry in a slot; for any entry, use TotalCharge.
  uint32_t SlotCharge() const {
    uint32_t charge;
    std::memcpy(&charge, charge_data, sizeof(charge));
    return charge;
  }
  void SetSlotCharge(uint32_t charge) {
    std::memcpy(charge_data, &charge, sizeof(charge));
  }
  inline size_t TotalCharge() const;

  // A standalone entry's helper is its own; any other is looked up in the
  // registry of the cache the entry belongs to.
  inline const Cache::CacheItemHelper* GetHelper(
      const S3FifoHelperRegistry& registry) const;

  bool HasRefs() const {
    return (state.load(std::memory_order_relaxed) & kRefMask) > 0;
  }
  bool InCache() const {
    return (state.load(std::memory_order_relaxed) & kInCache) != 0;
  }
  bool InProbation() const {
    return (state.load(std::memory_order_relaxed) & kInProbation) != 0;
  }
  bool IsStandalone() const { return (flags & kStandalone) != 0; }
  bool HasHeapKey() const { return (flags & kHeapKey) != 0; }
  const HeapKey* heap_key() const {
    assert(HasHeapKey());
    // The pointer is kept in the bytes of hash [1] (see SetKey).
    const HeapKey* key = nullptr;
    std::memcpy(&key, key_data + sizeof(uint64_t), sizeof(const HeapKey*));
    return key;
  }

  // The key of an entry whose key is not 16 bytes long. 16-byte keys need
  // the seed: see S3FifoCacheShard::KeyOf.
  Slice key() const { return Slice(heap_key()->data, heap_key()->size); }

  // Runs the deleter. The slot itself may still be read by a concurrent
  // Lookup, so it is retired separately (see Retire).
  void FreeValue(const S3FifoHelperRegistry& registry,
                 MemoryAllocator* allocator) {
    const Cache::CacheItemHelper* helper = GetHelper(registry);
    assert(helper);
    if (helper->del_cb) {
      helper->del_cb(value(), allocator);
    }
  }

  // Metadata charged per entry: the heap copy of a key that is not 16 bytes
  // long. The slot is charged with the table (GetTableMetaCharge).
  size_t CalcuMetaCharge(
      CacheMetadataChargePolicy metadata_charge_policy) const {
    if (metadata_charge_policy != kFullChargeCacheMetadata || !HasHeapKey()) {
      return 0;
    }
    return sizeof(HeapKey) - 1 + heap_key()->size;
  }

  size_t GetCharge(CacheMetadataChargePolicy metadata_charge_policy) const {
    const size_t total_charge = TotalCharge();
    if (total_charge == 0) {
      // A standalone entry CreateStandalone left uncharged: no charge at
      // all, not even for its heap key.
      return 0;
    }
    size_t meta_charge = CalcuMetaCharge(metadata_charge_policy);
    assert(total_charge >= meta_charge);
    return total_charge - meta_charge;
  }
};
static_assert(sizeof(S3FifoHandle) == 42 && alignof(S3FifoHandle) == 2,
              "three slots and 2 bytes of padding fill a 128-byte group");
static_assert(std::atomic<uint16_t>::is_always_lock_free &&
                  std::atomic<uint8_t>::is_always_lock_free,
              "a slot's atomics must not need a lock");
static_assert(sizeof(S3FifoHandle::HeapKey*) <= sizeof(uint64_t),
              "a heap-key pointer must fit in hash [1]");
static_assert(sizeof(Cache::ObjectPtr) <= sizeof(S3FifoHandle::value_data),
              "a value pointer must fit in value_data");

// Three slots per 128-byte group. Slot i is s[i % 3] of group i / 3.
struct alignas(128) S3FifoSlotGroup {
  static constexpr size_t kSlots = 3;
  S3FifoHandle s[kSlots];
  char pad[2];
};
static_assert(sizeof(S3FifoSlotGroup) == 128, "a group is two cache lines");

// An entry outside the table (S3FifoHandle::kStandalone): from
// CreateStandalone, or an insert the table cannot hold. Never in a slot, so
// it can keep what a slot narrows: the helper pointer and the full charge.
struct S3FifoStandaloneHandle : public S3FifoHandle {
  const Cache::CacheItemHelper* helper = nullptr;
  size_t total_charge = 0;
};

// The CacheItemHelpers of one cache, so that a slot holds a one-byte index
// instead of an 8-byte pointer. Append-only: an index, once handed out, names
// its helper for the life of the cache, so readers (deleters, eviction
// callbacks, GetCacheItemHelper) index it without a lock. Entries with the
// 256th and later distinct helpers are slotless (see S3FifoHandle's Layout).
class S3FifoHelperRegistry {
 public:
  static constexpr size_t kMaxHelpers = 255;

  // IndexOf's answer once every index is taken.
  static constexpr uint8_t kFull = 255;

  // helper's index, registering it on first sight; kFull if it is new and
  // the registry is full. Thread-safe: lock-free once helper is registered.
  uint8_t IndexOf(const Cache::CacheItemHelper* helper);

  const Cache::CacheItemHelper* Get(uint8_t index) const {
    assert(index < kMaxHelpers);
    // Acquire pairs with the release store in IndexOf. Every reader also
    // reached the slot through the chain's or a handle's own ordering, so
    // this is belt and braces.
    return helpers_[index].load(std::memory_order_acquire);
  }

  size_t size() const { return count_.load(std::memory_order_relaxed); }

 private:
  // Open addressing over helper pointers, at most half full. Each cell holds
  // index + 1, 0 when empty; a cell, once set, never changes, so a probe
  // without the lock either finds helper or reaches an empty cell. A custom
  // table rather than UnorderedMap: every insert looks its helper up here, and
  // UnorderedMap offers no lookup that is safe beside a concurrent insert, so
  // each lookup would take mutex_, one lock shared by every shard.
  static constexpr size_t kMapCells = 512;
  static size_t CellOf(const Cache::CacheItemHelper* helper) {
    return static_cast<size_t>(
        (reinterpret_cast<uintptr_t>(helper) * uint64_t{0x9E3779B97F4A7C15}) >>
        (64 - 9));  // 9 = log2(kMapCells)
  }

  // Probes from the home cell of helper; returns its index, or sets *cell to
  // the empty cell that ended the probe and returns kFull (kFull here means not
  // registered, not that the registry is full).
  uint8_t Probe(const Cache::CacheItemHelper* helper, size_t* cell) const;

  std::array<std::atomic<const Cache::CacheItemHelper*>, kMaxHelpers>
      helpers_{};
  std::array<std::atomic<uint8_t>, kMapCells> cells_{};
  std::atomic<size_t> count_{0};
  port::Mutex mutex_;
};

size_t S3FifoHandle::TotalCharge() const {
  if (IsStandalone()) {
    return static_cast<const S3FifoStandaloneHandle*>(this)->total_charge;
  }
  return SlotCharge();
}

const Cache::CacheItemHelper* S3FifoHandle::GetHelper(
    const S3FifoHelperRegistry& registry) const {
  if (IsStandalone()) {
    return static_cast<const S3FifoStandaloneHandle*>(this)->helper;
  }
  return registry.Get(helper_index);
}

// Index of the ghost queue: maps a ghost hash to the ring position of its
// latest record. Open addressing with linear probing and backward-shift
// deletion, at most half full, so a probe touches about one cache line and
// nothing is allocated or freed except when the ring is resized with the
// slot table (Rehash).
// UnorderedMap (util/hash_containers.h) is not used: without folly it is
// std::unordered_map, which allocates a node under the shard mutex for every
// recorded ghost. The ghost queue itself is described at
// S3FifoCacheShard::ghost_ring_.
class S3FifoGhostIndex {
 public:
  static constexpr size_t kNotFound = std::numeric_limits<size_t>::max();

  // Index bytes per ghost record it is sized for: two 8-byte buckets per
  // record, so the index stays at most half full.
  static constexpr size_t kBytesPerEntry = 2 * 2 * sizeof(uint32_t);

  // Bytes of the table, 0 before the first Rehash.
  size_t AllocatedBytes() const {
    return table_ ? (mask_ + 1) * sizeof(Entry) : 0;
  }
  // Index of hash's entry, or kNotFound. Valid until the next Set, Erase,
  // EraseAt or Rehash.
  size_t Find(uint32_t hash) const {
    if (size_ == 0) {
      return kNotFound;
    }
    for (size_t i = Home(hash);; i = (i + 1) & mask_) {
      if (table_[i].pos == kEmpty) {
        return kNotFound;
      }
      if (table_[i].hash == hash) {
        return i;
      }
    }
  }
  uint32_t PosAt(size_t i) const {
    assert(table_[i].pos != kEmpty);
    return table_[i].pos;
  }
  // Sets hash's position, adding the entry if absent.
  void Set(uint32_t hash, uint32_t pos) {
    assert(pos != kEmpty);
    size_t i = Home(hash);
    while (table_[i].pos != kEmpty && table_[i].hash != hash) {
      i = (i + 1) & mask_;
    }
    if (table_[i].pos == kEmpty) {
      ++size_;
      assert(2 * size_ <= mask_ + 1);
    }
    table_[i] = Entry{hash, pos};
  }
  // Removes the entry at i (from Find), shifting back the entries after it
  // that would otherwise become unreachable.
  void EraseAt(size_t i) {
    assert(table_[i].pos != kEmpty);
    for (size_t j = (i + 1) & mask_; table_[j].pos != kEmpty;
         j = (j + 1) & mask_) {
      // j may fill the hole at i unless its home lies after i, up to j.
      if (((j - Home(table_[j].hash)) & mask_) >= ((j - i) & mask_)) {
        table_[i] = table_[j];
        i = j;
      }
    }
    table_[i].pos = kEmpty;
    --size_;
  }
  size_t size() const { return size_; }

 private:
  friend class S3FifoCacheShard;
  friend class ::ROCKSDB_NAMESPACE::S3FifoGhostIndexTest;
  // Test-only (the shard uses Find and EraseAt): erases hash's entry, if
  // present.
  bool Erase(uint32_t hash) {
    const size_t i = Find(hash);
    if (i == kNotFound) {
      return false;
    }
    EraseAt(i);
    return true;
  }
  static constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();
  struct Entry {
    uint32_t hash;
    uint32_t pos;
  };
  static_assert(kBytesPerEntry == 2 * sizeof(Entry), "two buckets per entry");
  // Moves every entry into table, an EmptyTable(bits) the caller allocated
  // first (so a bad_alloc leaves the index as it was), with its position
  // mapped through remap. The table must hold size() entries at most half
  // full.
  template <typename Remap>
  void Rehash(std::unique_ptr<Entry[]> table, int bits, Remap remap) {
    assert((size_t{1} << bits) >= 2 * size_);
    std::unique_ptr<Entry[]> old = std::move(table_);
    const size_t old_length = old ? mask_ + 1 : 0;
    Install(std::move(table), bits);
    for (size_t i = 0; i < old_length; ++i) {
      if (old[i].pos != kEmpty) {
        size_t j = Home(old[i].hash);
        while (table_[j].pos != kEmpty) {
          j = (j + 1) & mask_;
        }
        table_[j] = Entry{old[i].hash, remap(old[i].pos)};
      }
    }
  }
  // Empties the index and sizes it for up to max_entries entries, for tests
  // (S3FifoGhostIndexTest); a shard sizes its index with Rehash.
  void Reset(size_t max_entries) {
    const int bits = BitsFor(max_entries);
    Install(EmptyTable(bits), bits);
    size_ = 0;
  }
  // log2 of the table size for max_entries entries, at most half full.
  static int BitsFor(size_t max_entries) {
    int bits = 1;
    while ((size_t{1} << bits) < 2 * max_entries) {
      ++bits;
    }
    return bits;
  }
  static std::unique_ptr<Entry[]> EmptyTable(int bits) {
    std::unique_ptr<Entry[]> table(new Entry[size_t{1} << bits]);
    for (size_t i = 0; i < (size_t{1} << bits); ++i) {
      table[i].pos = kEmpty;
    }
    return table;
  }
  void Install(std::unique_ptr<Entry[]> table, int bits) {
    table_ = std::move(table);
    shift_ = 64 - bits;
    mask_ = (size_t{1} << bits) - 1;
  }
  // Fibonacci hashing: the top bits of the product spread ghost hashes
  // that differ only in low bits.
  size_t Home(uint32_t hash) const {
    return static_cast<size_t>((uint64_t{hash} * 0x9E3779B97F4A7C15U) >>
                               shift_);
  }
  std::unique_ptr<Entry[]> table_;
  size_t mask_ = 0;
  // 64 - log2(table size), set by Install. The initial 64 is never used:
  // Home runs only once a table is allocated.
  int shift_ = 64;
  size_t size_ = 0;
};

// A single shard of S3FifoCache.
//
// Eviction policy (S3-FIFO). Each shard has three queues, which the paper
// calls small, main and ghost and this code calls probation, resident and
// ghost. The ghost queue holds only 32-bit key hashes, no entries.
// Probation, resident and the aside list together hold every in-cache entry.
// 1. Insert: a new entry goes to the probation tail. If its key is in the
//    ghost queue, it goes to resident instead (just before the hand) and the
//    ghost is consumed.
// 2. Hit: a Lookup increments the entry's freq, saturating at kMaxFrequency
//    (3). It never moves the entry, so a hit takes no lock.
// 3. Probation eviction: the probation head with freq >= kPromoteThreshold (2)
//    moves to resident, with freq reset to 0. Otherwise it is evicted and its
//    key hash is recorded in the ghost queue. The ghost drops its oldest
//    hashes while it holds more hashes than the table holds entries at its
//    load factor (or than the shard has entries, if more), or more total
//    victim charge than capacity_ (see ghost_ring_). Resident victims are
//    not recorded.
// 4. Resident eviction (CLOCK): resident is a ring whose hand
//    (resident_hand_) points at its oldest entry. The hand passes an entry
//    with freq > 0, decrementing it, and evicts an entry at 0. A promoted
//    entry is linked just before the hand, so the hand reaches it last.
// 5. Queue choice: probation evicts first while its unpinned charge, plus the
//    incoming charge if the new entry will enter probation, exceeds its
//    budget, 12% of the charge the shard can give entries (kProbationPercent,
//    ProbationBudget), or when resident is empty; otherwise resident evicts
//    first. Either way the other queue evicts too if need remains, so the
//    budget only picks the queue: it is not a fixed split, and eviction can
//    take probation below it. Only unpinned probation charge counts (see
//    ProbationUnpinnedUsage). At the occupancy limit (the table at its
//    reservation and full to its load factor), the occupancy eviction of one
//    entry that every new key makes compares entries instead of charge:
//    probation goes first while its unpinned entries, plus one for a new
//    entry that joins probation (a zero-charge one too), exceed 12% of the
//    entries in the table (see ProbationUnpinnedEntries). A charge comparison
//    there would let small one-time entries take most of the slots while
//    their charge stays under budget. Evictions for charge compare charges,
//    at the occupancy limit too.
// A pinned entry is never evicted: probation moves it to its tail, the
// resident hand passes it, and after kPinnedRotationsPerCall such moves (per
// probation pass; per resident call until an idle pass, see
// kPinnedRotationsPerCall) the next ones go to the aside list (see
// aside_slot_).
//
// Differences from the paper:
// - The budget is 12% instead of 10% (see kProbationPercent).
// - The budget picks the queue that evicts first instead of fixing the queue
//   sizes.
// - The ghost queue is bounded by the entries the slot table holds at its load
//   factor (or the shard's entry count, if more) and by capacity in victim
//   charge, not by the main queue's size, and holds 32-bit hashes, so a
//   collision can admit a new key to resident (at freq 0, so it is evicted on
//   its first visit unless hit or pinned first).
// - When kMaxResidentIdlePasses passes over resident evict nothing (every
//   entry pinned or hot), eviction stops instead of evicting a hot entry.
// - Pinned entries rotate or go to the aside list.
//
// Table. The design follows AutoHyperClockCache (cache/clock_cache.h):
// chained hashing whose chain entries live in the slot table (coalesced, with
// one chain per home, so chains never merge), over 42-byte slots (three per
// 128-byte group, see S3FifoHandle) that never move, in an address range
// reserved up front and mapped lazily.
// - A home is a hash bucket: HomeOf picks it from the low bits of hash[0].
// - Each slot has two independent parts. The home part (head) is the first
//   entry of the chain of home i = slot index - kFirstSlot, and always
//   belongs to that home. The entry part (everything else) holds whichever
//   entry was given the slot, of any home. An entry takes its home's slot if
//   it is free, otherwise any free slot; its home's chain links to it through
//   head and chain_next. The chain walk to an entry in its home's slot reads
//   one cache line; to an entry elsewhere, two. A hit on a slot at group
//   position 1 also touches the group's second line (see S3FifoHandle).
// - Slots 0 and 1 are the dummy heads of the probation and resident queues;
//   slot kFirstSlot + max_length_ is the dummy head of the aside list.
// - Growth (linear hashing): the table starts with kInitialLength homes and,
//   before an insert, adds homes one at a time while the entries in the
//   table (occupancy_) would exceed 3/5 of the homes. Each step splits one
//   chain by one more hash bit; entries are relinked, never moved. A Lookup
//   racing a split can miss a present key (never crash or loop). Such misses
//   are rare, so a miss is not retried.
// - A removed or overwritten entry's value is freed at once, but its slot
//   returns to the free list only after epoch reclamation (MaybeReclaim, or
//   Reclaim when a slot is needed now), so a lock-free Lookup never sees a slot
//   change identity under it.
//
// Capacity. Under kFullChargeCacheMetadata the slot table and the ghost queue
// sized from it count against capacity (MetaChargeFor; the table alone with
// charge_ghost_metadata off, see MetaCharge): 128/3 bytes per home the table
// has grown to (a 128-byte group holds three; the total is rounded up, see
// TableChargeFor), plus 24 bytes per ghost ring slot, the ring being the power
// of two at or above the entries the table holds at its load factor
// (GhostChargeFor). That is 219 bytes per shard at construction (171 without
// the ghost), growing with the entries (about 71 bytes per entry for the table
// at the 3/5 load factor, plus 24 to 48 for the ghost) and shrinking back once
// the shard is emptied (by EraseUnRefEntries, by a capacity cut that evicts
// every entry, or at the next insert that finds it empty; an insert whose own
// eviction empties the shard cannot shrink past the evicted entries' slots, see
// EvictionCannotMakeRoom). A shard needs well over that much capacity to hold
// any entry.
//
// Reservation. Each shard reserves address space for
// min(kMaxLength, max(2048, shard capacity / 64)) homes up front, in 128-byte
// groups of three slots (at most 2.7 MiB), and touches it as the table grows.
// Below the cap the reservation is about 2/3 of capacity. On Linux with the
// default overcommit setting it costs address space plus the pages the table
// has touched (about 10 KiB per shard from construction with transparent huge
// pages not set to "always"; with "always" the kernel may back a touched part
// with a 2 MiB page);
// under vm.overcommit_memory=2 it counts toward the commit limit, and on
// Windows it is committed up front. If a shard cannot reserve it,
// MakeSharedCache returns nullptr.
// Below the cap and above the 2048-home floor the table holds about one entry
// per 107 bytes of the capacity it was built for: capacity / 64 homes
// (kMinAvgCharge), 3/5 of them filled. The table is at its occupancy limit
// when it is at its reservation (which includes the cap) and full to its load
// factor. Then each new key also evicts one entry whatever the charge
// (occupancy eviction, Stats::occupancy_evictions).
// The cap: slot indexes are 16 bits, so a shard holds at most kMaxLength
// (65532) homes, about 39K entries at the 3/5 load factor, whatever its
// capacity. A shard is useful up to about 39K times its average entry charge,
// e.g. about 154 MiB of 4 KiB entries or 19 MiB of 512-byte entries; past that,
// new keys also cause occupancy eviction. The default num_shard_bits keeps
// shards at most kMaxShardSize, which fits 4 KiB average entries; caches of
// smaller entries should raise num_shard_bits (see "Shard size" at the top of
// this file). Separately, below the cap, the table never grows past its
// reservation, made for the capacity at construction: a SetCapacity raise
// beyond that does not grow it, so new keys also cause occupancy eviction once
// it fills, for 4 KiB entries past about 38x that capacity (4096 / 107)
// (S3FifoCache::ReportProblems reports this; its num_shard_bits is for a cache
// built at the current capacity).
//
// Example. Starting from 4 homes, A, B, D and C are inserted in that order.
// By the low bits of their hashes, A and B belong to home 0 (B's third bit
// is 1), D to home 1 and C to home 3. B finds home 0's slot taken by A and
// lands in slot 3. Before D, the table grows to 5 homes: home 0 splits into
// homes 0 and 4, moving B to home 4 without moving its slot. D finds home 1's
// slot taken by B and lands in slot 6. Inserting C grows the table twice, to
// 7 homes, and C takes its home's slot. The result:
//
//   slot  home part (head)   entry part
//    0    probation queue dummy head
//    1    resident queue dummy head
//    2    home 0 -> slot 2   A
//    3    home 1 -> slot 6   B (a home-4 entry)
//    4    home 2 -> none     free
//    5    home 3 -> slot 5   C
//    6    home 4 -> slot 3   D (a home-1 entry)
//    7    home 5 -> none     free
//    8    home 6 -> none     free
//
//   Probation queue: A -> B -> D -> C, in insertion order, unrelated to the
//   slots.
class ALIGN_AS(CACHE_LINE_SIZE) S3FifoCacheShard final : public CacheShardBase {
 public:
  // NOTE: the eviction_callback ptr is saved, as it is assumed to be kept
  // alive in Cache. helpers is the cache's helper registry, shared by its
  // shards; a slot's helper index means something only in that registry.
  S3FifoCacheShard(size_t capacity, bool strict_capacity_limit,
                   bool use_adaptive_mutex,
                   CacheMetadataChargePolicy metadata_charge_policy,
                   bool charge_ghost_metadata, MemoryAllocator* allocator,
                   const Cache::EvictionCallback* eviction_callback,
                   std::shared_ptr<S3FifoHelperRegistry> helpers);
  ~S3FifoCacheShard();
  S3FifoCacheShard(const S3FifoCacheShard&) = delete;
  S3FifoCacheShard& operator=(const S3FifoCacheShard&) = delete;
  S3FifoCacheShard(S3FifoCacheShard&&) = delete;
  S3FifoCacheShard& operator=(S3FifoCacheShard&&) = delete;

 public:  // Type definitions expected as parameter to ShardedCache
  using HandleImpl = S3FifoHandle;
  using HashVal = UniqueId64x2;
  using HashCref = const HashVal&;

 public:  // Function definitions expected as parameter to ShardedCache
  static constexpr size_t kInlineKeySize = 16;

  // A 16-byte key gets HyperClockCache's bijective hash; any other key a
  // seeded 128-bit hash. Sharding uses the upper half of [0], homes the
  // lower bits of [0].
  static inline HashVal ComputeHash(const Slice& key, uint32_t seed) {
    HashVal out;
    if (key.size() == kInlineKeySize) {
      HashVal in;
      // NOTE: endian dependence, as in HyperClockCache
      std::memcpy(&in, key.data(), kInlineKeySize);
      BijectiveHash2x64(in[1], in[0] ^ seed, &out[1], &out[0]);
    } else {
      Hash2x64(key.data(), key.size(), seed, &out[1], &out[0]);
    }
    return out;
  }
  static inline uint32_t HashPieceForSharding(HashCref hash) {
    return Upper32of64(hash[0]);
  }

  // The seed ComputeHash was called with, needed to recover 16-byte keys.
  // Set once by S3FifoCache before use; standalone shards in tests use 0.
  void SetHashSeed(uint32_t seed) { hash_seed_ = seed; }

  // Sets the capacity and evicts, by the policy, until usage fits, nothing
  // unpinned remains, or the resident clock gives up with hot unpinned entries
  // left (see kMaxResidentIdlePasses), so usage can stay above the new
  // capacity. The slot table cannot grow past its reservation, made for the
  // capacity at construction: raising capacity beyond what it holds does not
  // grow it, so once the table is full new keys also cause occupancy eviction,
  // as in HyperClockCache.
  void SetCapacity(size_t capacity);

  // Set the flag to reject insertion if the cache is full.
  void SetStrictCapacityLimit(bool strict_capacity_limit);

  // Like Cache methods, but with an extra "hash" parameter.
  // priority is deliberately ignored: placement is inferred from access
  // frequency (freq), not declared by the caller, so HIGH entries must earn
  // residency through re-access like any other entry.
  Status Insert(const Slice& key, HashCref hash, Cache::ObjectPtr value,
                const Cache::CacheItemHelper* helper, size_t charge,
                S3FifoHandle** handle, Cache::Priority priority);

  S3FifoHandle* CreateStandalone(const Slice& key, HashCref hash,
                                 Cache::ObjectPtr obj,
                                 const Cache::CacheItemHelper* helper,
                                 size_t charge, bool allow_uncharged);

  // helper, create_context, priority and stats are ignored: with no secondary
  // cache configured this is a primary-only lookup. Secondary promotion is
  // handled by CacheWithSecondaryAdapter above the shard, as with LRU.
  // A hit increments freq, saturating at kMaxFrequency.
  S3FifoHandle* Lookup(const Slice& key, HashCref hash,
                       const Cache::CacheItemHelper* helper,
                       Cache::CreateContext* create_context,
                       Cache::Priority priority, Statistics* stats);

  // Lookup, Ref and a Release that neither erases nor frees take no lock (a
  // probation 0 <-> 1 ref change by a thread without a ReaderSlot credits
  // slotless_pinned_ with atomics). A Release takes mutex_ only when it drops
  // the last ref of an entry it must erase (erase_if_last_ref) or free
  // (detached or standalone). Being over capacity never makes a Release
  // erase, as in HyperClockCache: the next insert evicts. Inserts, erases,
  // eviction, SetCapacity and the bulk operations take mutex_; the getters
  // (GetUsage, GetPinnedUsage, GetOccupancyCount, GetTableAddressCount) do
  // not.
  bool Release(S3FifoHandle* handle, bool useful, bool erase_if_last_ref);
  bool Ref(S3FifoHandle* handle);
  void Erase(const Slice& key, HashCref hash);

  size_t GetUsage() const;

  // Without mutex_, as HyperClockCache does: scans the slot table, so the
  // shard lock is never held for it. Exact at quiescence. The scan is
  // O(homes in use), and the rocksdb.block-cache-pinned-usage property runs
  // it with the DB mutex held, once per column family in its aggregated
  // form; HyperClockCache has the same cost. The scan is not announced as a
  // reader, so a long or preempted scan does not hold back slot reuse; only
  // each slot that looks pinned is announced while its charge is read.
  size_t GetPinnedUsage() const;
  size_t GetOccupancyCount() const;

  // Homes in use: the number of homes the table has grown to.
  size_t GetTableAddressCount() const;

  void ApplyToSomeEntries(
      const std::function<void(const Slice& key, Cache::ObjectPtr value,
                               size_t charge,
                               const Cache::CacheItemHelper* helper)>& callback,
      size_t average_entries_per_lock, size_t* state);

  void EraseUnRefEntries();

  // The key of h, using buf as storage for a 16-byte key.
  Slice KeyOf(const S3FifoHandle* h, UniqueId64x2* buf) const;

  // The registry h's helper index refers to.
  const S3FifoHelperRegistry& helpers() const { return *helpers_; }

 public:  // other function definitions
  // Test-only: charge of entries in probation, including probation entries set
  // aside. Takes mutex_.
  size_t TEST_GetProbationUsage() const;

  // Test-only: charge of probation entries with no external reference, the
  // quantity the budget is compared with. Folds every ReaderSlot first, as
  // SetCapacity does. Takes mutex_.
  size_t TEST_GetProbationUnpinnedUsage();

  // Test-only: every ReaderSlot's pinned probation charge as of the last fold
  // applied, without folding. A fold reads each slot's probation_pinned into
  // its chunk's folded values and folded_slot_sum_ (see FoldSlotsLocked and
  // FoldSlotsPeriodic). Takes mutex_.
  size_t TEST_GetFoldedSlotSum() const;

  // Test-only: current probation budget derived from capacity. Takes
  // mutex_.
  size_t TEST_GetProbationBudget() const;

  // Test-only: records in the ghost queue, an upper bound on the keys it
  // remembers. Takes mutex_.
  size_t TEST_GetGhostSize() const;

  // Test-only: ghost_charge_, the charge the ghost's charge bound sees. Takes
  // mutex_.
  size_t TEST_GetGhostCharge() const;

  // Test-only: the ghost's record bound (GhostCountBound). Takes mutex_.
  size_t TEST_GetGhostCountBound() const;

  // Test-only: bytes allocated for the ghost ring and its index, measured
  // from the allocations, not from GhostChargeFor. Takes mutex_.
  size_t TEST_GetGhostBytes() const;

  // Probation list only; resident entries are not visible here, nor entries
  // set aside. Walk it with TEST_Next.
  void TEST_GetProbationList(S3FifoHandle** fifo);
  S3FifoHandle* TEST_Next(const S3FifoHandle* h) const { return Next(h); }

  // The slot index of h, counted from slot 0 (the probation queue's dummy
  // head).
  size_t TEST_IndexOf(const S3FifoHandle* h) const { return IndexOf(h); }

  // Number of entries in the probation queue, for unit tests. Takes mutex_.
  size_t TEST_GetProbationSize();

  // probation_entries_: the entries that belong to probation, in its queue
  // or set aside. Takes mutex_.
  size_t TEST_GetProbationEntries();

  // Test-only: the unpinned probation entries the occupancy-limit queue
  // choice compares. Folds every ReaderSlot first. Takes mutex_.
  size_t TEST_GetProbationUnpinnedEntries();

  // Test-only: entries with kInProbation, counted by walking the probation
  // queue and the aside list. Takes mutex_.
  size_t TEST_CountProbationEntries();

  // Times the free list was rebuilt from the table (RebuildFreeSlots), for
  // unit tests. Takes mutex_.
  uint64_t TEST_GetFreeSlotRebuilds();

  // Whether the free list holds exactly the unoccupied slots below the used
  // homes, each once, with consistent links. Takes mutex_.
  bool TEST_FreeListMatchesTable();

  // Entries on the aside list, for unit tests.
  size_t TEST_GetAsideSize();

  // Unpinned entries on the aside list (waiting to be returned to the queue),
  // for unit tests. Takes mutex_.
  size_t TEST_GetAsideUnpinned();

  // Test-only: aside entries a walk cut short still owes (aside_owed_).
  // Takes mutex_.
  size_t TEST_GetAsideOwed();

  // Test-only: lets a test hold the shard lock to show that hits on a thread
  // with a ReaderSlot do not take it.
  DMutex& TEST_GetMutex() const { return mutex_; }

  // Readers [0, ReaderSlotCount()) get a ReaderSlot in every shard (see
  // kReaderSlotChunks); readers past it get none.
  static constexpr size_t ReaderSlotCount() {
    return kReaderSlotChunks * kReaderSlotsPerChunk;
  }

  // Test-only: the calling thread's ThreadReader index, giving the thread a
  // reader if it has none yet; UINT32_MAX once the thread is exiting.
  static uint32_t TEST_ThreadReaderIndex();
  // The number of ThreadReaders the process has created (never decreases).
  static size_t TEST_ThreadReaderCount();
  // Whether the calling thread holds a ThreadReader (does not create one).
  static bool TEST_HasThreadReader();
  // ReaderSlot chunks installed in this shard.
  size_t TEST_ReaderSlotChunks() const;

  // Test-only: bytes of one installed ReaderSlot chunk (its slots and their
  // folded values), and of the shard's fold state, its installed chunks.
  static size_t TEST_ReaderSlotChunkBytes();
  size_t TEST_FoldStateBytes() const;

  // Test-only: sets the index below which a thread's first use prefers to
  // reuse a free ThreadReader (ReaderSlotCount() unless a test lowers it, so
  // that a few threads stand in for thousands); returns the previous one.
  static size_t TEST_SetPreferredReaders(size_t bound);

  // Eviction and table counters, for tests and debugging. The first twelve
  // count since construction; the last two are taken now.
  struct Stats {
    // Entries evicted only to keep the table's load factor once it is at
    // its reservation (occupancy eviction: by new keys, not by charge).
    uint64_t occupancy_evictions = 0;

    // Pinned entries an eviction pass rotated past instead of evicting: moved
    // to the probation tail, or passed (not moved) by the resident hand.
    // Includes entries whose claim CAS lost to a concurrent Lookup.
    uint64_t pinned_rotations = 0;

    // Pinned entries an eviction pass moved to the aside list.
    uint64_t set_aside = 0;

    // Entries handed out outside the table because it had no free slot
    // (strict or not; see "Entries the table cannot hold" in the S3FifoCache
    // comment).
    uint64_t table_full_standalone = 0;

    // Entries handed out outside the table because the helper registry was
    // full (S3FifoHelperRegistry::kMaxHelpers distinct helpers already).
    uint64_t helper_overflow_standalone = 0;

    // Entries handed out outside the table because their total charge does
    // not fit a slot's 32 bits.
    uint64_t large_charge_standalone = 0;

    // Inserts without a handle that were dropped: admitted, but the table had
    // no free slot; or the helper registry was full (admitted or not).
    uint64_t table_full_dropped = 0;
    uint64_t helper_overflow_dropped = 0;

    // Inserts the table had no free slot for while slots retired for
    // in-flight Lookups waited for reclamation (a Lookup in flight, or one
    // stalled inside its announcement, holds back slot reuse on its shard; the
    // table does not grow for those slots, see HoldersExceedLoadFactor):
    // handed out standalone with a handle, dropped without. Not counted in
    // table_full_*.
    uint64_t reclaim_wait_standalone = 0;
    uint64_t reclaim_wait_dropped = 0;

    // Eviction calls whose aside walk stopped at kAsideReturnChunksPerEviction
    // chunks (only without strict_capacity_limit) with the need unmet and
    // entries left to visit, like HyperClockCache's
    // eviction_effort_exceeded_count.
    uint64_t aside_walks_cut_short = 0;

    // Probation entries evicted with freq 0, i.e. never hit since insertion
    // (placeholders included: zero-charge kNoopCacheItemHelper entries, see
    // IsPlaceholder). Resident victims are not counted.
    uint64_t evicted_without_hit = 0;

    // Inserts the ghost queue sent to resident: the key was a probation
    // victim it still remembered.
    uint64_t ghost_readmissions = 0;

    // Entries on the aside list.
    size_t aside_entries = 0;

    // Retired slots stamped and waiting for in-flight Lookups.
    size_t limbo_slots = 0;
  };

  // Takes mutex_; walks the aside list and limbo_.
  Stats GetStats();

  // What S3FifoCache::ReportProblems reads from a shard, under mutex_: its
  // current state, and running totals since construction.
  struct ProblemCounters {
    // Inserts not cached (standalone with a handle, or dropped) since the
    // shard was built: no free slot in a full table; no free slot while
    // retired slots waited for in-flight Lookups; a full helper registry.
    uint64_t table_full_uncached = 0;
    uint64_t reclaim_wait_uncached = 0;
    uint64_t helper_overflow_uncached = 0;
    size_t usage = 0;
    size_t capacity = 0;
    size_t occupancy = 0;

    // The table at its reservation, its entries at 95% or more of the load
    // factor's limit, and usage below capacity: the table, not capacity,
    // limits what the shard holds.
    bool limited_by_table = false;
  };
  ProblemCounters GetProblemCounters() const;

  // Whether the slot table could not be reserved at construction. Such a
  // shard holds nothing and must not be used; MakeSharedCache returns
  // nullptr instead of a cache with one.
  bool ReservationFailed() const { return slots_base_ == nullptr; }

  // Prints the slot reservation (homes per shard) and charge_ghost_metadata;
  // both are fixed at construction, so no lock is needed.
  void AppendPrintableOptions(std::string& str) const;

  // Returns the address space a shard with this capacity reserves for its
  // slot table at construction: kFirstSlot (2) queue heads, one slot for each
  // of the MaxLengthFor(capacity) homes and one aside-list head, rounded up to
  // whole 128-byte S3FifoSlotGroups.
  static size_t ReservationBytes(size_t capacity) {
    const size_t slots = kFirstSlot + MaxLengthFor(capacity) + 1;
    return (slots + S3FifoSlotGroup::kSlots - 1) / S3FifoSlotGroup::kSlots *
           sizeof(S3FifoSlotGroup);
  }

  // Metadata charge of a table of `homes` homes: 128/3 bytes per home, the
  // share of a 128-byte group, rounded up for the whole table.
  static size_t TableChargeFor(size_t homes) {
    return (homes * sizeof(S3FifoSlotGroup) + S3FifoSlotGroup::kSlots - 1) /
           S3FifoSlotGroup::kSlots;
  }

  // Ghost ring length for a table of `homes` homes: the power of two at or
  // above the entries the table holds at its load factor (at least 1).
  static size_t GhostRingLengthFor(size_t homes) {
    const size_t entries =
        std::max<size_t>(1, homes * kGrowNumerator / kGrowDenominator);
    size_t length = 1;
    while (length < entries) {
      length *= 2;
    }
    return length;
  }

  // Bytes of the ghost ring and its index for a table of `homes` homes: 8 of
  // ring and 16 of index per ring slot.
  static size_t GhostChargeFor(size_t homes);

  // Metadata charged under kFullChargeCacheMetadata for a table of `homes`
  // homes: the slot table and the ghost queue sized from it.
  static size_t MetaChargeFor(size_t homes) {
    return TableChargeFor(homes) + GhostChargeFor(homes);
  }

  // This shard's metadata charge under kFullChargeCacheMetadata for a table
  // of `homes` homes: MetaChargeFor, or the table alone when the ghost is not
  // charged (charge_ghost_metadata_).
  size_t MetaCharge(size_t homes) const {
    return charge_ghost_metadata_ ? MetaChargeFor(homes)
                                  : TableChargeFor(homes);
  }

  // The table reserves capacity / kMinAvgCharge homes (at least
  // kMinMaxLength, at most kMaxLength). A workload averaging less than about
  // 5/3 x kMinAvgCharge per entry (the 3/5 load factor) fills it before
  // capacity and then also has occupancy eviction. HyperClockCache's
  // min_avg_entry_charge is per entry; this is per home. Above kMaxLength
  // homes (shards over 4 MiB) the cap, not kMinAvgCharge, sets the table
  // size.
  static constexpr size_t kMinAvgCharge = 64;

  // The fewest homes a shard reserves (the 2048-home floor in the class
  // comment's Reservation paragraph).
  static constexpr size_t kMinMaxLength = 2048;

  // Capped at kMaxLength (see the class comment's Reservation paragraph).
  static size_t MaxLengthFor(size_t capacity) {
    return std::min(std::max(kMinMaxLength, capacity / kMinAvgCharge),
                    kMaxLength);
  }

  // Slot indexes are 16 bits and kNoLink is 0xFFFF, so every slot index,
  // up to the aside head at kFirstSlot + max_length_, must be below it.
  static constexpr uint16_t kNoLink = 0xFFFF;

  // 65532. The literal 2 is kFirstSlot, declared in the private section below,
  // where a static_assert checks that the two agree.
  static constexpr size_t kMaxLength = size_t{kNoLink} - 1 - 2 /*kFirstSlot*/;

  // Most homes GrowForRetiredSlots adds beyond the slot holders, about 11 KiB
  // of table: room for the slots retired while a reader scan is slow
  // (thousands of reader threads), not only for 2 * kReclaimInterval.
  static constexpr size_t kRetiredSlotRoom = 256;

  // The most entries a shard of this capacity holds: its table's homes
  // (MaxLengthFor) at the load factor.
  static size_t MaxEntriesFor(size_t capacity) {
    return MaxLengthFor(capacity) * kGrowNumerator / kGrowDenominator;
  }

 private:
  friend class S3FifoCache;

  // Slots 0 and 1 are the queue dummy heads; homes start at kFirstSlot.
  static constexpr uint16_t kProbationSlot = 0;
  static constexpr uint16_t kResidentSlot = 1;
  static constexpr uint16_t kFirstSlot = 2;
  static_assert(kMaxLength == size_t{kNoLink} - 1 - kFirstSlot,
                "the aside head, the highest slot index, is below kNoLink");

  // Homes the table starts with and the load factor it grows at: more entries
  // in the table (occupancy_) than kGrowNumerator / kGrowDenominator of the
  // homes grows the table by one home, until max_length_. A table out of free
  // slots because entries erased or overwritten while pinned hold them (with
  // the entries the insert itself just evicted, when no Lookup holds back
  // reclamation) also grows; one out of free slots because retired slots wait
  // for reclamation grows only by a bounded room (GrowForRetiredSlots).
  // kInitialLength = 4 keeps an empty shard's metadata charge at 219 bytes, 171
  // of table and 48 of ghost (171 with charge_ghost_metadata off; see Capacity
  // in the class comment); 3/5 is AutoHyperClockCache's load factor
  // (kMaxLoadFactor = 0.60).
  static constexpr size_t kInitialLength = 4;
  static constexpr size_t kGrowNumerator = 3;
  static constexpr size_t kGrowDenominator = 5;

  S3FifoHandle* Slot(uint16_t index) const {
    return &slots_base_[index / S3FifoSlotGroup::kSlots]
                .s[index % S3FifoSlotGroup::kSlots];
  }

  // The slot index of table position i: a home below max_length_, or
  // max_length_ itself for the aside slot. MaxLengthFor keeps it below
  // kNoLink.
  uint16_t SlotIndexAt(size_t i) const {
    assert(i <= max_length_);
    return static_cast<uint16_t>(kFirstSlot + i);
  }
  uint16_t IndexOf(const S3FifoHandle* h) const {
    const size_t offset =
        static_cast<size_t>(reinterpret_cast<const char*>(h) -
                            reinterpret_cast<const char*>(slots_base_));
    const size_t group = offset / sizeof(S3FifoSlotGroup);
    const size_t pos = offset % sizeof(S3FifoSlotGroup) / sizeof(S3FifoHandle);
    assert(pos < S3FifoSlotGroup::kSlots);
    return static_cast<uint16_t>(group * S3FifoSlotGroup::kSlots + pos);
  }
  S3FifoHandle* Next(const S3FifoHandle* h) const { return Slot(h->next); }
  S3FifoHandle* Prev(const S3FifoHandle* h) const { return Slot(h->prev); }

  S3FifoHandle* probation() const { return Slot(kProbationSlot); }
  S3FifoHandle* resident() const { return Slot(kResidentSlot); }
  S3FifoHandle* aside() const { return Slot(aside_slot_); }

  // Home index of hash for the given linear-hashing length info.
  static size_t HomeOf(uint64_t length_info, HashCref hash);
  static bool KeyMatches(const S3FifoHandle* h, const Slice& key,
                         HashCref hash);

  // Lock-free: the entry with key, or nullptr.
  S3FifoHandle* FindInTable(const Slice& key, HashCref hash) const;

  // Under mutex_: links e at the head of its home chain, publishing it.
  void LinkIntoChain(S3FifoHandle* e);

  // Under mutex_: unlinks e from its home chain, leaving e's chain_next.
  void UnlinkFromChain(S3FifoHandle* e);

  // Under mutex_: one linear-hashing step, splitting one home's chain.
  void GrowOneHome();

  // Under mutex_: GrowOneHome, adding the step's metadata charge to usage_.
  void GrowOneHomeCharged();

  // Under mutex_: a free slot, preferring home's slot; nullptr if none. It
  // leaves the free list with next == prev == kNoLink.
  S3FifoHandle* AllocateSlot(size_t home);

  // Under mutex_: links the unoccupied slot idx at the head of the free list.
  void PushFreeSlot(uint16_t idx);

  // Under mutex_: unlinks the free slot h from the free list.
  void UnlinkFreeSlot(S3FifoHandle* h);

  // Under mutex_: whether inserting one more entry would grow the table.
  bool WouldGrowOnNewInsert() const;

  // Under mutex_: whether the entries in the table plus the detached entries
  // that still hold slots (detached_slots_) plus own_evicted, counting a new
  // one, exceed the load factor. own_evicted: the slots the calling insert
  // has evicted so far, passed only when no retired slot waits for
  // reclamation (limbo_ empty after a Reclaim); they are retired only after
  // mutex_ is released, so they hold slots now although no Lookup holds them
  // back. A table with no free slot grows only then (InsertItem step 6).
  // Otherwise the missing slots are retired ones waiting for in-flight Lookups:
  // they come back when those Lookups end, while a growth would stay for good,
  // so beyond GrowForRetiredSlots' room the insert is not cached instead (a
  // reclaim wait).
  bool HoldersExceedLoadFactor(size_t own_evicted) const;

  // InsertItem step 6, before Reclaim: when no slot is free while retired
  // slots wait for reclamation, grows the table by one charged home, as long
  // as it stays within kRetiredSlotRoom homes of the slot holders (entries,
  // detached entries, the slots this insert evicted and the new entry), the
  // growth fits the capacity, and the table's metadata stays within 1/64 of
  // the capacity. Retired slots come back about two reclamation intervals
  // (2 * kReclaimInterval calls) after they retire, later with many reader
  // threads, while a full table keeps only 2/5 of its homes free: below about
  // 80 homes (shards of large entries) it runs out first in steady state, and
  // a table with fewer free homes than kRetiredSlotRoom (up to about 640
  // homes) can when reader scans are slow or a Lookup stalls. Reclaim would
  // then scan every reader under mutex_ on many inserts. The table grows only
  // as far as the inserts need, and the room stays until it empties (a stalled
  // Lookup can make it grow the whole room). Its metadata also lowers the
  // largest entry the shard admits by as much. Returns whether it grew.
  bool GrowForRetiredSlots(size_t total_charge, size_t own_evicted);

  // Under mutex_: whether the table is as large as it gets and full to its
  // load factor, so a new key also causes occupancy eviction (one entry).
  bool AtOccupancyLimit() const;

  // Under mutex_: once no entry is in the table, returns it to its initial
  // homes (and their charge), or to the fewest that still cover every slot
  // in use. With keep_free_slot (an insert about to take a slot), it keeps
  // one more home when the slots in use fill every home below that length,
  // so the insert still finds a free slot. Heap keys of reclaimed slots go to
  // heap_keys, as in Reclaim.
  void ShrinkTableIfEmpty(std::vector<S3FifoHandle::HeapKey*>* heap_keys,
                          bool keep_free_slot);

  // Under mutex_: the shortest table that keeps every occupied slot, at least
  // kInitialLength homes (what ShrinkTableIfEmpty shrinks an empty table to);
  // with keep_free_slot, one home longer when the occupied slots fill every
  // home below that length, so it holds a free slot for an insert.
  size_t LowestLengthKeepingOccupiedSlots(bool keep_free_slot) const;

  // Under mutex_: the free list := the unoccupied slots of homes
  // 0..used_length_-1, after a shrink drops the homes above them.
  void RebuildFreeSlots();

  // Whether an entry of total_charge cannot fit even in an empty shard, so
  // evicting for it would only empty the shard.
  bool NeverFits(size_t total_charge) const;

  // Under mutex_: whether evicting every unpinned entry still leaves no room
  // for an entry of total_charge beside the pinned entries outside the table
  // (detached or standalone; detached_pinned_usage_) and the table's metadata
  // charge once shrunk. An empty shard is judged by NeverFits. needs_slot: the
  // entry takes a slot (is not slotless), so the shrunk table keeps a free
  // slot for it (see ShrinkTableIfEmpty). May Reclaim, adding to heap_keys.
  //
  // Why the shrink stops at occupied slots (this matters only under
  // kFullChargeCacheMetadata, where a smaller table lowers the metadata
  // charge): the slots this insert's eviction frees stay occupied at least
  // until mutex_ is released, as they are retired only then and freed only
  // after reclamation. So during this insert the table can shrink only down
  // to the highest slot occupied now. An entry that fits only beside a
  // smaller table would empty the shard and still not fit, so (under
  // strict_capacity_limit, or without a handle) it evicts nothing and is
  // refused or dropped.
  bool EvictionCannotMakeRoom(size_t total_charge, bool needs_slot,
                              std::vector<S3FifoHandle::HeapKey*>* heap_keys);

  // Metadata charge of the table and its ghost ring and index
  // (MetaCharge(used_length_)): the table alone with charge_ghost_metadata
  // off, and 0 without kFullChargeCacheMetadata.
  size_t GetTableMetaCharge() const;

  // Metadata charge of the next growth step a new key's insert would take (one
  // home), or 0 for an overwrite, a table that need not grow, or uncharged
  // metadata. Called once per step.
  size_t TableGrowthChargeOnInsert(const Slice& key, HashCref hash) const;

  // The metadata charge of one more home: 42 or 43 bytes (128/3 per home,
  // see TableChargeFor), plus the ghost ring's growth when the step doubles it
  // and the ghost is charged (see MetaCharge), or 0 when metadata is not
  // charged.
  size_t HomeCharge() const;

  // Whether the table has grown past the length an empty table shrinks to.
  bool TableAboveInitialLength() const {
    return used_length_ > std::min(kInitialLength, max_length_);
  }

  // Insert an item into the slot table and append it to probation, or to
  // resident if its key is in the ghost queue (consuming the ghost).
  // Older unpinned items are evicted as necessary. Frees heap_key on a
  // non-OK status.
  Status InsertItem(const Slice& key, HashCref hash,
                    S3FifoHandle::HeapKey* heap_key, Cache::ObjectPtr value,
                    const Cache::CacheItemHelper* helper, size_t total_charge,
                    S3FifoHandle** handle);

  // An entry outside the table, as CreateStandalone returns.
  static S3FifoStandaloneHandle* NewStandalone(
      HashCref hash, S3FifoHandle::HeapKey* heap_key, Cache::ObjectPtr value,
      const Cache::CacheItemHelper* helper, size_t total_charge);
  static void FreeStandalone(S3FifoHandle* h);

  // Unlinks e from its queue or the aside list. remove_probation_charge says
  // whether to remove e's charge from probation_usage_, since the caller may
  // already have cleared kInProbation when claiming e (and MoveToTail passes
  // false for a probation entry, whose charge stays in probation).
  void FIFO_Remove(S3FifoHandle* e, bool remove_probation_charge);

  // Links e at the tail of queue. Appending to probation requires
  // kInProbation already set; FIFO_Remove and FIFO_Append do not touch state.
  void FIFO_Append(S3FifoHandle* queue, S3FifoHandle* e);

  // FIFO_Append without the probation charge, also for the aside list.
  void LinkAtTail(S3FifoHandle* queue, S3FifoHandle* e);

  // Moves a linked entry to the tail of queue (probation, resident or
  // aside) without changing any charge: an entry set aside stays charged
  // to its queue.
  void MoveToTail(S3FifoHandle* e, S3FifoHandle* queue);

  // Checks up to kAsideChecksPerEviction entries at the head of the aside
  // list: an unpinned one returns to the tail of its queue, a pinned one to
  // the aside tail.
  void ReturnUnpinnedAside();

  // Visits up to kAsideReturnChunk entries at the head of the aside list,
  // like ReturnUnpinnedAside, and no more than aside_walk_left_.
  void ReturnUnpinnedAsideChunk();

  // Counts one visit of the aside head against aside_walk_left_ and
  // aside_owed_.
  void CountAsideVisit();

  // Moves a linked, pinned entry to the aside tail.
  void SetAside(S3FifoHandle* e);

  // Unpinned probation charge, the quantity the budget is compared with.
  // Why: a pinned entry can be neither evicted nor promoted, so long-lived
  // pins (cache reservations, pinned index and filter blocks) must not hold
  // probation over budget and stop the resident clock.
  // What: probation_usage_ minus the charge pinned in probation
  // (ProbationPinned: the locked counters, slotless_pinned_ and the
  // ReaderSlots' shares, the other threads' from the last fold applied and
  // the caller's own read live).
  // Accuracy: exact after a locked fold at quiescence (FoldSlotsLocked with
  // no ref change in flight; the periodic FoldSlotsPeriodic reads the slots
  // without mutex_ and applies that reading later), and for pins the calling
  // thread takes and releases itself. Between folds it trades some accuracy
  // for not folding under mutex_ on inserts: another thread's lock-free ref
  // changes reach it usually within about ReaderWorkInterval() inserts or
  // erases and at most about two intervals (no fold starts while one is in
  // flight), plus the fold's walk; and pins the caller took that another
  // thread released since the last fold still count in the caller's share
  // until the next fold, so the caller can see more of probation pinned than
  // is and let resident pay an eviction probation could have paid. Folding
  // whenever the caller's own share moved far would remove that, at the cost
  // of a walk over every ReaderSlot under mutex_ on those inserts. A stale
  // value only reorders which queue pays for an eviction.
  size_t ProbationUnpinnedUsage();

  // Unpinned probation entries, the quantity compared with 12% of the entries
  // at the occupancy limit: probation_entries_ minus the entries pinned in
  // probation, summed and as stale as in ProbationUnpinnedUsage. Pinned
  // entries are excluded for the same reason: a probation pass can only move
  // them, so counting them would keep probation first while each pass rotates
  // up to kPinnedRotationsPerCall of them before it frees a slot.
  size_t ProbationUnpinnedEntries();

  // Periodic unlocked fold, run by the insert or erase whose MaybeReclaim set
  // work.fold: reads every ReaderSlot into the half of its chunk's folded
  // values that is not applied, and sums them, without mutex_ (the walk grows
  // with the threads in the process, so, like ScanReaders, it is kept out of
  // the lock), then takes mutex_ only to make that half the applied one
  // (applied_half_) and install the sum in folded_slot_sum_.
  void FoldSlotsPeriodic();

  // Release's slow path for the last ref, when the entry must be erased or
  // freed. Takes mutex_ itself, so the caller must not hold it.
  bool ReleaseLastRefSlow(S3FifoHandle* e, bool erase_if_last_ref);

  // Erase or overwrite: clears both bits of e in one step, unlinks it from
  // its queue and the table. Returns true when no ref held it, so the
  // caller frees it; otherwise it stays charged until its last Release.
  bool Detach(S3FifoHandle* e);

  // Under mutex_: removes a claimed or detached entry from the table.
  void RemoveFromTable(S3FifoHandle* e);

  // The resident entry after e in clock order, skipping the dummy head.
  S3FifoHandle* ResidentNext(S3FifoHandle* e);

  // Whether an entry with this helper and charge (metadata excluded) is a
  // placeholder: a zero-charge kNoopCacheItemHelper entry, as
  // CacheWithSecondaryAdapter inserts to record recent use of a key. Insert
  // and eviction both decide through it, so they agree under any metadata
  // charge policy.
  static bool IsPlaceholder(const Cache::CacheItemHelper* helper,
                            size_t charge);
  bool IsPlaceholder(const S3FifoHandle* e) const;

  // Frequency counter range and promotion threshold (policy steps 2 and 3). A
  // Lookup saturates at kMaxFrequency; a probation head at or above
  // kPromoteThreshold is promoted, below it is evicted. Why these values:
  // S3-FIFO (SOSP '23) keeps a 2-bit counter, so 3 is the largest count, and
  // promotes an entry hit more than once, so an entry read once (for example
  // by a scan) never reaches resident.
  static constexpr uint8_t kMaxFrequency = 3;
  static constexpr uint8_t kPromoteThreshold = 2;

  // Resident clock bound (policy step 4; every stop rule of the resident pass
  // is listed at EvictFromResident).
  // Rule: EvictFromResident gives up after this many consecutive idle passes.
  // An idle pass is a pass over resident that evicts nothing and does not set
  // aside the entry it started at. 4 is 3 passes to drain a saturated counter
  // and 1 to reap.
  // Effect: an unpinned entry whose counter is c when the call starts
  // survives it if 4 - c hits (lock-free, refilling the counter) land on it
  // before the hand's fourth visit; with counters at 3, one hit each anywhere
  // in the call is enough. So the clock gives up only when every remaining
  // entry is pinned or hit that often: in practice in small shards whose
  // entries are all hot (in a 16K-entry shard every entry would need a hit
  // within about three passes). Only the resident pass stops; EvictToFit
  // says what then happens to the insert.
  // Why: a shard whose every entry is that hot keeps them rather than evict
  // one for a new key, which measured faster and with a higher hit ratio than
  // evicting.
  static constexpr int kMaxResidentIdlePasses = 4;

  // Pinned entries an eviction pass rotates (moves to the probation tail, or
  // passes with the resident hand) before it sets the next ones aside:
  // counted per call in probation, where a call meets each pinned entry at most
  // once; in resident, counted per call until a pass evicts nothing (an idle
  // pass resets the count). This is far more than a shard normally has pinned
  // at once, so normally only a mostly pinned shard sets entries aside. But a
  // call whose evicting passes carry the hand around resident more than once
  // (e.g. a large SetCapacity cut) can pass the same pinned entry again and
  // count it again, and so set entries aside in a shard that is not mostly
  // pinned.
  static constexpr size_t kPinnedRotationsPerCall = 64;

  // Aside entries each eviction checks first (ReturnUnpinnedAside): a small
  // constant cost per eviction that slowly cycles the list. A burst of
  // unpinned aside entries is returned by the chunked walk in EvictNeed.
  static constexpr int kAsideChecksPerEviction = 2;

  // Aside entries an eviction that falls short returns between two passes
  // over the queue (see EvictNeed). Chunks let the walk stop as soon as the
  // need is met, instead of relinking the whole list first.
  static constexpr size_t kAsideReturnChunk = 64;

  // Chunks one eviction call for an insert returns at most without
  // strict_capacity_limit (an insert makes up to three such calls). When
  // nearly every entry stays pinned, each release of an aside entry flags the
  // shard, and a walk of the whole list would cost each eviction time in
  // proportion to the pinned entries, under the mutex. The walk moves the
  // pinned entries it visits to the aside tail, and later evictions continue
  // where this one stopped (aside_walk_left_). Under strict_capacity_limit, and
  // in a shrink (SetCapacity), the walk is not bounded: an insert fails only
  // when the unreferenced entries cannot make room (as HyperClockCache turns
  // off its eviction effort cap under strict). See AsideChunkLimit.
  static constexpr size_t kAsideReturnChunksPerEviction = 2;

  // While a walk stopped at kAsideReturnChunksPerEviction owes entries
  // (aside_owed_), one eviction in this many returns a chunk before its pass
  // over the queue. Every eviction would drain the owed entries 4x sooner but
  // cost an insert into a mostly pinned shard about as much again.
  static constexpr uint32_t kAsideOwedEvictionsPerChunk = 4;

  // The most aside chunks one eviction call for an insert returns:
  // kAsideReturnChunksPerEviction, or no limit under strict_capacity_limit.
  // Under mutex_.
  size_t AsideChunkLimit() const {
    return strict_capacity_limit_ ? SIZE_MAX : kAsideReturnChunksPerEviction;
  }

  // The probation share used by the queue choice (policy step 5 has the
  // rule). It never caps an insert: an entry larger than the whole budget
  // enters probation over budget and is decided on its turn like any other.
  // Probation shrinks toward it as entries are promoted and as readmissions
  // (ghost hits, see ghost_ring_) go straight to resident; on a warm shard
  // whose hot set is already resident it can stay well above it.
  // Shard-internal: not an option. On shards small enough that the share
  // rounds to zero the budget is zero, so probation evicts first for any
  // insert, except one that adds no probation charge (zero charge, a ghost hit
  // or slotless) while probation holds no unpinned charge. Why 12%: S3-FIFO
  // (SOSP '23) sizes its small queue at 10% of the cache. In cache_bench with
  // the full S3-FIFO policy, 12% missed less when the cache already hit above
  // 0.9, and 10% slightly less under cache pressure.
  static constexpr size_t kProbationPercent = 12;

  // Probation budget: floor(base * 12 / 100) computed as
  // base/100*12 + (base%100)*12/100, which is exact without overflowing on
  // large capacities. base is the charge the shard can give entries:
  // capacity_ minus the metadata charge of the table and its ghost
  // (GetTableMetaCharge, nonzero only under kFullChargeCacheMetadata), so 12%
  // means the same share of entry charge for any entry size. Used by the
  // queue choice (policy step 5). Evaluated at each use, so SetCapacity can
  // never leave a stale bound behind.
  size_t ProbationBudget() const;

  // What an insert is about to link into probation, for the queue choice
  // (EvictFromQueues): the part of its charge that probation will hold, and
  // whether it adds a probation entry. A zero-charge entry adds an entry and
  // no charge; a slotless insert, SetCapacity and CreateStandalone add
  // neither.
  struct IncomingProbation {
    size_t charge = 0;
    bool adds_entry = false;
  };

  // Evicts until usage_ + charge fits capacity_, by policy steps 3-5 (see the
  // policy overview at S3FifoCacheShard). It also stops when no unpinned entry
  // remains, when the resident clock gives up (kMaxResidentIdlePasses) with
  // hot unpinned entries left, or, without strict_capacity_limit, when the
  // unpinned entries left are on the aside list beyond the walk's bound
  // (AsideChunkLimit), so usage can stay above capacity. If together the two
  // passes free too little, the insert is admitted over capacity (non-strict,
  // with a handle), dropped (no handle) or refused (strict, with a handle),
  // and a SetCapacity cut can leave usage above capacity. Total capacity
  // decides whether to evict; policy step 5 picks the queue that evicts first
  // (EvictFromQueues), and the other queue is tried if need remains, so a
  // pinned preferred queue falls back instead of stranding evictable entries.
  // Pinned resident entries are passed without decrementing freq. Promotion
  // touches only links: usage_ is unchanged by a move between queues. The
  // probation pass consumes its head each step, so it ends after at most the
  // initial number of entries; the resident pass stops by the rules at
  // EvictFromResident. An all-pinned shard terminates having evicted nothing.
  // This function is not thread safe - it needs to be executed while holding
  // the mutex_.
  // aside_chunks bounds the aside walk (AsideChunkLimit(), or SIZE_MAX for a
  // shrink).
  void EvictToFit(size_t charge, IncomingProbation incoming,
                  autovector<S3FifoHandle*>* deleted, size_t aside_chunks);

  // What one eviction call must free, and what it has freed so far. Charge
  // and entries are counted separately, so zero-charge entries cannot make
  // an entry-count target evict without limit.
  struct EvictionData {
    // aside_chunks: AsideChunkLimit(), or SIZE_MAX for a shrink.
    explicit EvictionData(size_t chunks) : aside_chunks(chunks) {}
    size_t need_charge = 0;
    size_t need_count = 0;
    size_t freed_charge = 0;
    size_t freed_count = 0;

    // Most aside chunks the walk in EvictNeed returns.
    size_t aside_chunks;
    bool Done() const {
      return freed_charge >= need_charge && freed_count >= need_count;
    }
  };

  // One eviction attempt for data: up to kAsideChecksPerEviction aside checks,
  // one aside chunk every kAsideOwedEvictionsPerChunk-th call while a walk cut
  // short owes entries (aside_owed_), then one EvictFromQueues round. If
  // that falls short, aside entries are returned kAsideReturnChunk at a time,
  // with a round after each chunk, until data is Done, the walk has visited
  // every aside entry present when it began (possibly in an earlier call), or
  // data->aside_chunks chunks were returned. May return with data not Done.
  void EvictNeed(EvictionData* data, IncomingProbation incoming,
                 autovector<S3FifoHandle*>* deleted);

  // Picks the queue that evicts first by policy step 5, then runs the
  // probation and resident passes once (resident again after a promoting
  // probation fallback).
  void EvictFromQueues(EvictionData* data, IncomingProbation incoming,
                       autovector<S3FifoHandle*>* deleted);

  // Under mutex_: takes a claimed entry out of the table and the usage, and
  // records it in data and deleted.
  void EvictClaimed(S3FifoHandle* e, EvictionData* data,
                    autovector<S3FifoHandle*>* deleted);

  // Policy step 3: one sweep over probation from the head. Unpinned entries
  // at or above kPromoteThreshold move to resident just before the hand
  // (counter reset), unpinned entries below it are evicted and their keys
  // recorded in the ghost queue, and pinned entries move to the probation
  // tail, so long-lived pins are not re-walked by every eviction, or aside
  // once the pass has rotated kPinnedRotationsPerCall of them.
  // Stops once data is Done. Returns whether it promoted anything. Not
  // thread safe - call with mutex_ held.
  bool EvictFromProbation(EvictionData* data,
                          autovector<S3FifoHandle*>* deleted);

  // Policy step 4, the resident clock: the hand passes an entry with
  // freq > 0, decrementing it, and evicts one at 0; it passes pinned entries
  // without decrementing until this call has passed kPinnedRotationsPerCall of
  // them since its last idle pass (see kPinnedRotationsPerCall), then sets the
  // next ones aside. Passing an entry only advances the hand: no relinking.
  // The call stops at the first of:
  //   1. data is Done;
  //   2. resident is empty;
  //   3. kMaxResidentIdlePasses consecutive idle passes (defined there);
  //   4. an idle pass that spent no hit (every entry it met was pinned),
  //      since another pass would meet the same entries; an entry unpinned
  //      meanwhile is evicted by a later call.
  // Not thread safe - call with mutex_ held.
  void EvictFromResident(EvictionData* data,
                         autovector<S3FifoHandle*>* deleted);

  // The 32 bits of an entry's hash the ghost queue remembers.
  static uint32_t GhostHash(HashCref hash) { return Lower32of64(hash[0]); }
  // Records a probation victim's ghost hash and charge in the ghost queue,
  // dropping the oldest records beyond the bounds (GhostTrim; first the
  // oldest one if the ring is full). Allocates nothing. Notes when hash is the
  // inserting key's (ghost_insert_hash_).
  void GhostRecord(uint32_t hash, uint32_t charge);

  // Forgets a ghost hash: drops it from the index, so its ring record is
  // skipped when trimmed. Returns whether it was remembered.
  bool GhostTake(uint32_t hash);

  // Readmission of the record whose index entry is at i (from Find): drops
  // the index entry and zeroes the record's charge, so a consumed record
  // stops counting toward the charge bound at once (it still counts toward
  // the record bound until it reaches the ring head).
  void GhostConsumeAt(size_t i);

  // Drops the oldest records while the queue is over either bound (the
  // charge bound capacity_, the record bound GhostCountBound). Called when a
  // record is added, after SetCapacity, which can lower the charge bound, and
  // after the table shrinks. Erase leaves the ghost as is: it adds no
  // victims, and the ghost stays within the table's size.
  void GhostTrim();

  // The record bound, the one place its rule is written: the entries the
  // table holds at its load factor, or occupancy_ if more (a table whose
  // growth waits for capacity), but never more than the ring holds. It
  // follows the table rather than occupancy_ alone, so an insert that evicts
  // many entries does not also drop the older records. The table here is
  // base_length_: homes added only as room for retired slots
  // (GrowForRetiredSlots) do not count until the load factor needs them. The
  // charge bound is capacity_.
  size_t GhostCountBound() const;

  // Drops the oldest record, and its index entry if the record is the
  // latest of its hash.
  void GhostDropOldest();

  // Resizes the ghost ring and index to GhostRingLengthFor(homes), dropping
  // the oldest records that no longer fit. Called before the table grows or
  // shrinks to `homes` (so a bad_alloc leaves both consistent, though not the
  // insert or erase that called it; see GrowOneHome), so the ghost's
  // allocations, which GetTableMetaCharge counts, follow the table and are
  // never made during eviction.
  void GhostFitToTable(size_t homes);

  // Runs the eviction callback (or deleter) for evicted entries, overwritten
  // entries no longer referenced, and a handle-less insert dropped instead of
  // cached; frees standalone ones and retires the slots of the rest.
  void NotifyEvicted(const autovector<S3FifoHandle*>& evicted_handles);

  // Epoch-based reclamation for lock-free Lookup. A Lookup may still read a
  // slot whose entry was just removed, so the value is freed at once but the
  // slot is reused only after these steps:
  // 1. After the shard mutex is released by the insert, erase, capacity change
  //    or locked last Release that removed the entry, its slot is pushed on
  //    pending_ (Retire).
  // 2. Every kReclaimInterval (16) inserts and erases, MaybeReclaim stamps
  //    pending_ into one limbo_ batch with the current epoch_.
  // 3. Once per ReaderWorkInterval() inserts and erases, MaybeReclaim asks its
  //    caller to scan all ThreadReaders after the mutex is released
  //    (ScanReaders).
  // 4. A later MaybeReclaim frees every batch stamped before it asked for that
  //    scan, if the batch's epoch is older than the oldest epoch the scan found
  //    (FreeBatches). If such a batch must still wait and the epoch has not
  //    advanced since the newest batch was stamped, MaybeReclaim advances
  //    epoch_, so that the batch waits only for Lookups already running.
  // 5. Reclaim (an insert that finds no free slot beyond GrowForRetiredSlots'
  //    room; an insert that does not fit beside the current table and the
  //    pinned entries outside the table but would beside the smallest table,
  //    see EvictionCannotMakeRoom; or ShrinkTableIfEmpty) does steps 2-4 at
  //    once, under the mutex.
  //
  //   free --AllocateSlot--> in use --evict / erase / overwrite--> retired
  //    ^                                                              |
  //    |   2. stamp retired slots with epoch_                         |
  //    |   3. reader scan: oldest epoch a thread announces here       |
  //    +---- 4. free every batch stamped before that epoch <----------+
  //
  // Example (the values are only an example; ReaderWorkInterval() is 16, and
  // no other slot retires meanwhile). epoch_ is 7, and a Lookup L that
  // announced epoch 7 is still reading.
  // - Call 16 (an insert or erase): StampPending puts slots 12 and 30, retired
  //   since call 0, into batch {epoch 7, seq 3}, and MaybeReclaim asks for a
  //   scan covering seq <= 3. The caller scans after releasing the mutex; L
  //   still announces 7, so the scan finds 7.
  // - Call 32: batch 3's epoch 7 is not older than 7, so it waits. It is the
  //   newest batch and its epoch equals epoch_, so FreeBatches advances epoch_
  //   to 8: a Lookup starting now announces 8. Call 32 asks for a new scan; L
  //   has finished, so the scan finds no Lookup at epoch 7 (it finds 8 if a
  //   newer Lookup runs, or none).
  // - Call 48: batch 3 is older than what the scan found, so slots 12 and 30
  //   return to the free list.
  // seq says which batches a scan covers: one stamped after the scan was
  // asked for may hold a slot that a Lookup the scan missed can still reach.
  // epoch says which Lookups a batch waits for.
  //
  // Every thread owns one ThreadReader for the whole process (see
  // s3fifo_cache.cc). A Lookup announces this shard and its current epoch
  // there (then a seq_cst fence) before reading the table, and clears it after.
  // Values are not deferred: deleters and eviction callbacks run as soon as an
  // entry leaves the cache.

  // Pinned probation tracking. The queue choice (policy step 5) compares
  // probation's unpinned charge and entries, so the shard keeps the part of
  // probation that is pinned, counted where each ref change happens:
  //
  //   probation ref change                  counted in
  //   ------------------------------------  ---------------------------------
  //   lock-free 0 <-> 1 (Lookup, Release),  the thread's ReaderSlot
  //     thread with a ReaderSlot
  //   the same, thread without one          slotless_pinned_ (relaxed
  //     (exiting, or past the slots)          atomics)
  //   insert with a handle                  the inserting thread's ReaderSlot,
  //                                           or the locked counters if none
  //   under mutex_: last ref dropped by     probation_pinned_usage_ and
  //     an erasing or freeing Release         probation_pinned_entries_
  //     (ReleaseLastRefSlow); Erase or
  //     overwrite of a pinned entry (Detach)
  //
  //   ProbationPinned() = locked counters + slotless_pinned_
  //                       + folded_slot_sum_ (every slot at the last fold)
  //                       + caller's live slot - caller's folded slot
  //
  // The folds (FoldSlotsLocked, FoldSlotsPeriodic) bring the slots into
  // folded_slot_sum_. A ref change is counted once, in the place its own CAS
  // snapshot decides; a slot's value may wrap below zero (a thread may unpin
  // what another pinned), and only the sums mean anything.
  //
  // ReaderSlot: per (ThreadReader, shard), the net charge and the net number
  // of entries the reader's threads pinned in probation through lock-free
  // 0 <-> 1 ref changes and inserts with a handle; both wrap as size_t (a
  // thread may unpin what another pinned). Only the reader's current owner
  // writes it, and only on a probation ref change or such an insert. A reader
  // outlives its thread and passes to a later one together with its slots,
  // so no slot is ever read through freed thread-local state.
  struct ALIGN_AS(CACHE_LINE_SIZE) ReaderSlot {
    std::atomic<size_t> probation_pinned{0};
    std::atomic<size_t> probation_pinned_entries{0};

    // The owning reader's index: its chunk is index / kReaderSlotsPerChunk.
    size_t index = 0;

    // Adds one pinned entry of charge delta, or with delta and entries
    // negated (wrapped) removes one.
    void AddProbationPinned(size_t delta, size_t entries) {
      probation_pinned.store(
          probation_pinned.load(std::memory_order_relaxed) + delta,
          std::memory_order_relaxed);
      probation_pinned_entries.store(
          probation_pinned_entries.load(std::memory_order_relaxed) + entries,
          std::memory_order_relaxed);
    }
  };

  // A pinned share of probation: charge and entries. Both wrap as size_t.
  struct PinnedShare {
    size_t charge = 0;
    size_t entries = 0;
  };

  // Slots for readers [0, kReaderSlotChunks * kReaderSlotsPerChunk), 8192, far
  // more threads than a process normally runs at once (readers are reused after
  // their threads exit), at one cache line per slot only for chunks in use. A
  // reader past that, or an exiting thread, gets no slot and credits its
  // probation ref changes to slotless_pinned_ instead. A thread's first use
  // reuses a free reader below 8192 before a higher one (AcquireThreadReader in
  // s3fifo_cache.cc), so it gets a reader past that only when none below is
  // free: while more than 8192 threads hold readers at once, or while readers
  // below are kept by threads whose first use came from a pthread key
  // destructor (see MySlot). It keeps that reader until it exits, even if a
  // lower one is freed meanwhile. Slots are allocated 64 at a time, one
  // chunk per 64 readers, so a shard that few threads use holds one chunk
  // and a new chunk is allocated once per 64 readers.
  static constexpr size_t kReaderSlotsPerChunk = 64;
  static constexpr size_t kReaderSlotChunks = 128;

  // kReaderSlotsPerChunk ReaderSlots, allocated together with their folded
  // values: folded[applied_half_] holds each slot's share as of the last fold
  // applied, which the locked fold (FoldSlotsLocked) updates in place; the
  // periodic fold (FoldSlotsPeriodic) writes the other half without mutex_
  // and makes it the applied one under mutex_. One periodic fold, with A the
  // applied half and B the other:
  //
  //   1. An insert or erase, under mutex_: MaybeReclaim sets fold_in_flight_
  //      and hands the fold to its caller.
  //   2. The caller, without mutex_: reads every slot into folded[B] and
  //      sums them.
  //   2'. Meanwhile, under mutex_: a locked fold (SetCapacity) adds the slot
  //      changes to folded[A] and to folded_slot_sum_ in place.
  //   3. The caller, under mutex_: applied_half_ = B, folded_slot_sum_ = the
  //      sum from 2 (replacing any 2'), fold_in_flight_ cleared.
  //
  // A chunk installed after the walk in 2 passed it keeps zeros in that half,
  // matching a sum that left it out. So a shard's fold state is its installed
  // chunks (6 KiB each with 64-byte cache lines), whatever the highest reader
  // index.
  struct ReaderSlotChunk {
    ReaderSlot slots[kReaderSlotsPerChunk];
    PinnedShare folded[2][kReaderSlotsPerChunk];
  };

  // The calling thread's slot, allocating its chunk without mutex_ on first
  // use; nullptr when the thread has none (see above). Any first S3FifoCache
  // call that needs a reader (a Lookup, or one that reaches MySlot) gives the
  // thread its reader (OwnThreadReader); one made from a pthread key destructor
  // keeps it, and its slot index, for the life of the process, so churn of such
  // threads pushes later threads past the slots.
  ReaderSlot* MySlot();

  // The calling thread's slot if it already has a reader and its chunk is
  // installed in this shard; nullptr otherwise. Allocates nothing, so it is
  // safe under mutex_: a thread without a slot here has credited none.
  const ReaderSlot* ExistingSlot() const;

  // Credits a lock-free probation ref change of the calling thread (see
  // ReaderSlot::AddProbationPinned): to its ReaderSlot, or, if it has none, to
  // slotless_pinned_ with relaxed atomics. Takes no lock either way.
  void CreditProbationPin(size_t delta, size_t entries);

  // Locked fold: adds each ReaderSlot's pinned change since the last fold to
  // folded_slot_sum_. The values folded are kept in the applied half of each
  // chunk's folded values, so the owners' lines are only read. Needs mutex_;
  // allocates nothing; for the cold paths only (SetCapacity, test getters).
  // The periodic fold is FoldSlotsPeriodic.
  void FoldSlotsLocked();

  // The charge and entries pinned in probation: the locked counters, plus
  // slotless_pinned_, plus the ReaderSlots' shares (the others' as of the
  // last fold, the caller's live).
  PinnedShare ProbationPinned();

  // A ReaderSlot's current share, read relaxed.
  static PinnedShare ReadSlot(const ReaderSlot& slot);

  // Queues retired slots chained through next, values already released,
  // for StampPending. Safe without mutex_.
  void Retire(S3FifoHandle* first, S3FifoHandle* last);
  void RetireAll(const autovector<S3FifoHandle*>& handles);
  struct RetiredBatch {
    uint64_t epoch;

    // Stamping order, from 1.
    uint64_t seq;

    // Slot index of the first retired slot, chained through next.
    uint16_t first;
  };

  // Reader work MaybeReclaim hands to its caller, to run once it has
  // released mutex_.
  struct ReaderWork {
    // Scan the readers' announcements (ScanReaders).
    bool scan = false;

    // Read the ReaderSlots for the periodic fold (FoldSlotsPeriodic).
    bool fold = false;
  };

  // Called by each insert and erase. Every kReclaimInterval calls, stamps
  // queued slots and applies the last reader scan; once per
  // ReaderWorkInterval() calls it also asks for a new scan and, unless one is
  // still in flight, a new fold. Returns the reader work the caller must run
  // once it has released mutex_: both walks grow with the threads in the
  // process, so these regular walks are kept out of the lock. Reclaim, on an
  // insert that finds no free slot beyond GrowForRetiredSlots' room, in
  // EvictionCannotMakeRoom and in ShrinkTableIfEmpty, still scans under
  // mutex_.
  // Needs mutex_. Heap keys of reclaimed slots are added to heap_keys, for the
  // caller to free after releasing mutex_.
  ReaderWork MaybeReclaim(std::vector<S3FifoHandle::HeapKey*>* heap_keys);

  // Runs the reader work MaybeReclaim returned. Without mutex_.
  void RunReaderWork(const ReaderWork& work);

  // Stamps queued slots, scans the readers and frees every batch it can,
  // all under mutex_, for callers that need the slots now: an insert that
  // finds no free slot beyond GrowForRetiredSlots' room, EvictionCannotMakeRoom
  // and ShrinkTableIfEmpty.
  void Reclaim(std::vector<S3FifoHandle::HeapKey*>* heap_keys);

  // Under mutex_: moves pending_ to limbo_, stamped with the current epoch.
  void StampPending();

  // Under mutex_: returns to the free list the batches up to max_seq
  // stamped before oldest, the oldest epoch a scan found announced. If one of
  // them must wait and the epoch has not advanced since the newest batch was
  // stamped, advances it, so that it waits only for Lookups already in flight.
  void FreeBatches(uint64_t max_seq, uint64_t oldest,
                   std::vector<S3FifoHandle::HeapKey*>* heap_keys);

  // The oldest epoch a Lookup in this shard announces, or UINT64_MAX. It
  // covers every batch stamped before the call. Without mutex_.
  uint64_t OldestAnnouncedEpoch() const;

  // Without mutex_: the scan MaybeReclaim asked for; its result is applied
  // by a later MaybeReclaim.
  void ScanReaders();
  static void FreeHeapKeys(const std::vector<S3FifoHandle::HeapKey*>& keys);

  // Every kReclaimInterval calls, MaybeReclaim stamps pending_. Once a reader
  // scan has finished, a later MaybeReclaim call frees, under mutex_, every
  // batch the scan covers that no running Lookup can still read: the slots
  // retired over about ReaderWorkInterval() calls (16 or more). FreeBatches
  // reads each slot it frees (next link, flags, heap key), usually CPU cache
  // misses, so with many threads and a large table this hold can last longer
  // than a DistributedMutex waiter spins.
  static constexpr uint32_t kReclaimInterval = 16;

  // Calls to MaybeReclaim (inserts and erases) between two walks over every
  // reader: max(kReclaimInterval, min(readers / kReadersPerReaderTick,
  // homes / 8)), so every kReclaimInterval calls while the process has fewer
  // than 136 ThreadReaders or the table has fewer than 136 homes (136 is the
  // smallest count whose quotient by 8 exceeds kReclaimInterval). A locked
  // call pays for about kReadersPerReaderTick readers on average once the
  // table has as many homes as there are readers; a smaller table walks more
  // often, and one too small for the slots retired meanwhile grows room for
  // them (GrowForRetiredSlots).
  size_t ReaderWorkInterval() const;
  static constexpr size_t kReadersPerReaderTick = 8;

  // A size_t written only under mutex_ and read without it by the getters
  // (GetUsage, GetPinnedUsage, GetOccupancyCount).
  // Writes are relaxed load + store, so the lock holder pays no atomic
  // read-modify-write.
  class LockedSize {
   public:
    explicit LockedSize(size_t v) : v_(v) {}
    size_t Get() const { return v_.load(std::memory_order_relaxed); }
    LockedSize& operator=(size_t v) {
      v_.store(v, std::memory_order_relaxed);
      return *this;
    }
    LockedSize& operator+=(size_t d) { return *this = Get() + d; }
    LockedSize& operator-=(size_t d) { return *this = Get() - d; }

   private:
    std::atomic<size_t> v_;
  };

  // Layout. Lookup and a Release that neither erases nor frees run without
  // mutex_ and write only the slot (state, freq), the caller's ThreadReader
  // and, on a probation ref change, the caller's ReaderSlot (or, for a thread
  // without one, slotless_pinned_); the last Release of an aside entry also
  // sets aside_unpinned_, and pending_, scan_result_ and the periodic fold's
  // half of each chunk's folded values are written without mutex_ too. What
  // hits read sits on lines that no hit writes:
  // 1. Rarely written: by SetCapacity, SetStrictCapacityLimit, a growth or
  //    shrink step and an epoch advance (inside some inserts, erases,
  //    EraseUnRefEntries and SetCapacity): from capacity_ through slots_base_.
  //    Hits read only epoch_, length_info_ and slots_base_ from this group;
  //    capacity_ and strict_capacity_limit_ are here because they are rarely
  //    written, not because hits read them.
  // 2. Written by every insert, mostly under mutex_: from usage_ through
  //    scan_due_. slotless_pinned_ sits here on a line of its own, written by
  //    hits on threads without a ReaderSlot and read only under mutex_.
  // 3. reader_slot_chunks_, on lines of their own: read by every probation
  //    pin or unpin, written only when a chunk is installed (at most
  //    kReaderSlotChunks times per shard, possibly by a hit).
  // The slots are in their own mapping.

  // Set by the constructor's SetCapacity call.
  LockedSize capacity_;

  // Whether to reject insertion if cache reaches its full capacity.
  bool strict_capacity_limit_;

  // Whether MetaCharge counts the ghost (S3FifoCacheOptions::
  // charge_ghost_metadata).
  const bool charge_ghost_metadata_;

  uint32_t hash_seed_;

  // The epoch Lookups announce. Advanced only by FreeBatches, under mutex_
  // (called from MaybeReclaim and from Reclaim). Starts at 1: 0 means "not
  // announced" in ThreadReader::epoch and "not scanned yet" in scan_result_.
  std::atomic<uint64_t> epoch_;

  // Linear-hashing length info of the homes in use (see HomeOf), encoded as
  // (threshold << 8) | min_shift, with used_length_ == (1 << min_shift) +
  // threshold (see UsedLengthToLengthInfo). Written under mutex_ by GrowOneHome
  // and ShrinkTableIfEmpty; a shrink happens only while the table is empty.
  std::atomic<uint64_t> length_info_;

  S3FifoSlotGroup* slots_base_;

  // Charge counted against capacity_: entries in the table, referenced entries
  // outside it (detached while pinned, and standalone; see
  // detached_pinned_usage_), and under kFullChargeCacheMetadata the table's own
  // charge (GetTableMetaCharge).
  ALIGN_AS(CACHE_LINE_SIZE) LockedSize usage_;

  // The slot table: kFirstSlot + max_length_ + 1 slots (the last is the
  // aside head) in groups of three, mapped lazily and zero-initialized, so a
  // fresh slot has head == 0.
  TypedMemMapping<S3FifoSlotGroup> slots_;

  // Homes in use (kFirstSlot + used_length_ slots); max_length_, below, is
  // the most there can be. In this file a table's length is its number of
  // homes (used_length_, max_length_, kMinMaxLength, MaxLengthFor).
  size_t used_length_;

  // used_length_ without the homes GrowForRetiredSlots added as room for
  // retired slots, until the load factor needs them: what the ghost's count
  // bound follows (GhostCountBound), so that room does not raise the bound.
  // The ring and its charge still follow used_length_. Under mutex_.
  size_t base_length_ = 0;
  size_t max_length_;

  // Entries in the table. Read without mutex_ by GetOccupancyCount.
  LockedSize occupancy_;

  // Head of the free list, 0 when empty. The free list holds exactly the
  // unoccupied slots below the used homes, doubly linked through their
  // next and prev (unused while a slot is free; Lookup never reads them), so
  // AllocateSlot takes the home slot or the head in O(1) and reclamation
  // never rebuilds it. Under mutex_.
  uint16_t free_head_ = 0;

  // Times RebuildFreeSlots ran (only when an empty table shrinks). Under
  // mutex_.
  uint64_t free_slot_rebuilds_ = 0;

  // Counters GetStats reports; aside_entries and limbo_slots stay 0 here.
  // Under mutex_.
  Stats stats_;

  // Charge of entries that belong to probation (kInProbation), including those
  // on the aside list. Changed only when an entry joins or leaves probation
  // (FIFO_Append to probation, FIFO_Remove with remove_probation_charge);
  // MoveToTail and SetAside leave it unchanged. Promotion moves charge out of
  // this counter while usage_ stays unchanged. Under mutex_.
  size_t probation_usage_;

  // Entries that belong to probation, counted where probation_usage_ is
  // charged, so including those on the aside list. Pinned entries are
  // subtracted where it is compared (ProbationUnpinnedEntries). Under mutex_.
  size_t probation_entries_;

  // The part of the charge pinned in probation that changed under mutex_
  // (erasing a pinned entry, a locked Release, and the inserts with a handle
  // of a thread without a ReaderSlot); lock-free ref changes go to the
  // ReaderSlots, or to slotless_pinned_ for a thread without one. Wraps as
  // size_t. The budget excludes pinned charge (see ProbationUnpinnedUsage).
  size_t probation_pinned_usage_;

  // The entries pinned in probation, changed where probation_pinned_usage_
  // is. Wraps as size_t.
  size_t probation_pinned_entries_;

  // Probation pin credits of lock-free ref changes by threads without a
  // ReaderSlot (exiting, or past the slots; see kReaderSlotsPerChunk), added
  // with relaxed fetch_add so that Lookup and Release never take mutex_ for
  // them, and read under mutex_ next to the locked counters (ProbationPinned).
  // Each ref change is credited exactly once: to a ReaderSlot, here, or to the
  // locked counters. Wraps as size_t, as they do. Its own cache line, written
  // only by such threads.
  struct ALIGN_AS(CACHE_LINE_SIZE) SlotlessPinned {
    std::atomic<size_t> charge{0};
    std::atomic<size_t> entries{0};
  };
  SlotlessPinned slotless_pinned_;

  // Sum of the ReaderSlots' pinned shares as of the last fold.
  PinnedShare folded_slot_sum_;

  // Which half of each chunk's folded values (ReaderSlotChunk::folded) is
  // applied. Changed only under mutex_, by the caller a periodic fold was
  // handed to (fold_in_flight_ makes it the only one), which also reads it
  // during its walk without mutex_; relaxed.
  std::atomic<uint8_t> applied_half_{0};

  // A periodic fold was handed to a caller and is not applied yet. Under
  // mutex_.
  bool fold_in_flight_;

  // Charge of referenced entries outside the table: detached by Erase or
  // overwrite while pinned, or standalone.
  LockedSize detached_pinned_usage_;

  // Entries erased or overwritten while pinned that still hold their slots
  // (detached, not standalone), until their last Release. They leave
  // occupancy_ but not the table. Under mutex_.
  LockedSize detached_slots_;

  // Resident is a clock over its ring (ResidentNext skips the dummy head):
  //
  //   ... -> r7 -> r8 -> [new entries link here] -> r1 -> r2 -> ... -> r7
  //                newest                           oldest
  //                                                 ^ resident_hand_
  //
  // A second chance advances the hand instead of relinking the entry, and
  // the hand moves past an entry that leaves, so the order is the
  // FIFO-reinsertion order. When resident is empty, resident_hand_ points at
  // the resident dummy head. Under mutex_.
  S3FifoHandle* resident_hand_;

  // The aside walk in one place (the members below and EvictNeed have the
  // details). An eviction that meets a pinned entry after
  // kPinnedRotationsPerCall rotations sets it aside: still in the table and
  // charged to its queue, but off it. Its last Release sets aside_unpinned_.
  //
  //   state    event in an eviction call (EvictNeed)        next state
  //   -------  -------------------------------------------  ------------------
  //   any      aside_unpinned_ taken                        walking: left =
  //                                                         every aside entry
  //   walking  the queue passes fall short: return a chunk  walking; idle at
  //            of kAsideReturnChunk, pass again             left == 0
  //   walking  data->aside_chunks chunks returned, need     owed = left
  //            still not met (strict has no chunk limit)
  //   owed     every kAsideOwedEvictionsPerChunk-th         owed; idle at 0
  //            eviction: one chunk before the pass
  //   owed     aside_unpinned_ taken (once per walk cut     owed = left =
  //            short: aside_owed_extended_)                 every aside entry
  //
  // left is aside_walk_left_ and owed is aside_owed_. Without
  // strict_capacity_limit one eviction call visits at most
  // kAsideChecksPerEviction + kAsideReturnChunksPerEviction * kAsideReturnChunk
  // (130) aside entries; the owed chunk counts against the chunk limit.

  // Aside list: pinned entries an eviction met after kPinnedRotationsPerCall
  // rotations (per probation pass; per resident call until an idle pass, see
  // kPinnedRotationsPerCall), so that a mostly pinned shard is not re-walked by
  // every insert. An aside entry is still in the table and charged to its queue
  // (kInProbation unchanged); ReturnUnpinnedAside relinks it into its queue
  // once it is unpinned. Its dummy head is slot kFirstSlot + max_length_, just
  // past the last home the table can grow to.
  uint16_t aside_slot_;

  // Entries on the aside list. Under mutex_.
  size_t aside_entries_;

  // Aside entries the current walk (see EvictNeed) has yet to visit, from the
  // head: set to aside_entries_ when a walk takes aside_unpinned_ and lowered
  // by every aside visit, so a walk an eviction stops early continues in later
  // evictions, and ends once it has visited every entry present when it began.
  // Under mutex_.
  size_t aside_walk_left_;

  // Aside entries a walk stopped at kAsideReturnChunksPerEviction had yet to
  // visit, lowered by every aside visit and cleared when a chunk finds the list
  // empty. A release noticed while it is nonzero raises it to the whole list
  // with aside_walk_left_, since the released entry may be one the walk already
  // passed, once per walk cut short (aside_owed_extended_). While nonzero,
  // every kAsideOwedEvictionsPerChunk-th eviction returns a chunk first (see
  // EvictNeed). A chunk visits at most aside_walk_left_, which a new walk
  // resets, so entries erased from the list can leave this larger than what
  // remains to visit. Under mutex_.
  size_t aside_owed_ = 0;

  // Whether a release has raised aside_owed_ to the whole list since the walk
  // was cut short. Under mutex_.
  bool aside_owed_extended_ = false;

  // Evictions counted while a walk is owed, to pace its chunks. Under mutex_.
  uint32_t aside_owed_evictions_ = 0;

  // Set when an aside entry may have become unpinned: by its last Release,
  // or by SetAside if that Release raced with it. The next eviction takes it
  // and resets the walk counter (aside_walk_left_) to the whole list; the walk
  // then returns unpinned entries to their queue only in evictions that fall
  // short or while a walk is owed (see EvictNeed), so a released burst of pins
  // does not stay out of eviction's reach. A lock-free Release sets it with a
  // release store, which EvictNeed's acquire exchange pairs with; the other
  // stores are made under mutex_ and are relaxed.
  std::atomic<bool> aside_unpinned_;

  // Ghost queue (policy steps 1 and 3).
  //
  // What: ghost hashes (GhostHash) of keys recently evicted from probation,
  // no values, one record each. Re-inserting a remembered key is a ghost hit
  // (a readmission): the entry goes straight to resident, so an entry whose
  // reuse distance exceeds probation but not the whole shard is still
  // recognised as reused. Resident victims are never recorded: they already
  // had their chance. A hash collision only admits one entry to resident at
  // freq 0, where it is evicted on its first visit unless hit or pinned
  // first. Placeholder inserts (zero charge, kNoopCacheItemHelper, as
  // CacheWithSecondaryAdapter uses to record recent use) neither take nor
  // leave a record, so readmission credit reaches the real entry.
  //
  // Bounds (GhostTrim enforces them; oldest records go first): the records'
  // total charge at most capacity_, and the record count at most
  // GhostCountBound, which states that rule. The charge bound remembers about
  // one shard's worth of probation victims by charge, the unit of the budget,
  // so large victims cannot be remembered over many shards of traffic; a
  // victim larger than capacity_ is not recorded at all. The record bound
  // keeps ghost memory proportional to the table it shadows even for tiny or
  // zero charges. EraseUnRefEntries does not clear the ghost itself, but once
  // it empties the shard the table shrinks and the ghost with it, to
  // GhostRingLengthFor(kInitialLength) records, so keys evicted before the
  // clear are mostly forgotten. While pinned entries or retired slots keep
  // the table grown, the ghost keeps its records.
  //
  // Memory: the ring and index are sized from the table (GhostFitToTable), 8
  // bytes of ring and 16 of index per ring slot, and charged with it under
  // kFullChargeCacheMetadata unless charge_ghost_metadata is off (MetaCharge).
  //
  // Layout: records live in a power-of-two ring addressed by sequence number,
  // ring position = seq & (ghost_ring_length_ - 1):
  //
  //   seq   ghost_head_seq_   ...   ghost_head_seq_ + ghost_size_ - 1
  //         oldest record           newest record           (free slots)
  //
  // ghost_index_ maps a hash to the ring position of its latest record, so a
  // stale record (consumed by readmission, or superseded) is skipped when it
  // reaches the head; stale records still count toward the record bound.
  // Every index entry points at a live record, so a position names one
  // sequence number. The ring and its index allocate nothing once grown to the
  // bound, and growing never moves a record to another sequence number.
  //
  // A GhostSlot (a ring slot, not a table slot or a ReaderSlot) holds one
  // ghost record.
  struct GhostSlot {
    // Victim slot charge (victims are slot entries, so it is 32 bits), or 0
    // once the record is consumed by readmission. Only the ghost bound reads
    // it.
    uint32_t charge;
    uint32_t hash;
  };
  std::unique_ptr<GhostSlot[]> ghost_ring_;

  // Ring length, GhostRingLengthFor(used_length_) once constructed: a power
  // of two, resized only with the table (GhostFitToTable).
  size_t ghost_ring_length_;

  // Sequence number of the oldest record; records are ghost_head_seq_ up to
  // ghost_head_seq_ + ghost_size_.
  uint64_t ghost_head_seq_;
  size_t ghost_size_;
  S3FifoGhostIndex ghost_index_;

  // Total charge of the records in the ring: superseded records count,
  // consumed ones count 0 (GhostConsumeAt). TEST_GetGhostSize checks it
  // against the ring in debug builds.
  size_t ghost_charge_;

  // The inserting key's ghost hash, set by InsertItem before it evicts, and
  // whether GhostRecord recorded it since: an overwrite's own eviction can
  // take the key's old copy from probation, after the Find that said the key
  // was not remembered, and the insert then takes that record (step 7).
  // Valid only within one InsertItem, which sets both before it evicts.
  // Evictions of SetCapacity and CreateStandalone can still set the flag
  // later; nothing reads it until the next InsertItem resets it.
  uint32_t ghost_insert_hash_;
  bool ghost_insert_recorded_;

  // We don't count mutex_ as the cache's internal state so semantically we
  // don't mind mutex_ invoking the non-const actions.
  mutable DMutex mutex_;

  // From Cache, needed for delete
  MemoryAllocator* const allocator_;

  // A reference to Cache::eviction_callback_
  const Cache::EvictionCallback& eviction_callback_;

  // The cache's helper registry, shared by its shards.
  const std::shared_ptr<S3FifoHelperRegistry> helpers_;

  // Slots retired since the last StampPending (run by MaybeReclaim every
  // kReclaimInterval calls, and by Reclaim), as an index chained through next,
  // 0 when none. Pushed without mutex_.
  std::atomic<uint16_t> pending_;

  // Batches stamped so far. Under mutex_.
  uint64_t stamped_seq_;

  // The batches up to this seq are covered by the scan MaybeReclaim asked
  // for and not yet applied; 0 if none. Under mutex_.
  uint64_t scan_covers_seq_;

  // That scan's OldestAnnouncedEpoch, 0 until ScanReaders stores it.
  std::atomic<uint64_t> scan_result_;

  // Stamped batches waiting for in-flight Lookups, oldest first.
  std::vector<RetiredBatch> limbo_;

  // Calls to MaybeReclaim since its last kReclaimInterval tick, when it stamps
  // pending_. Under mutex_.
  uint32_t reclaim_ticks_;

  // Calls counted toward ReaderWorkInterval(), and whether a reader scan
  // is due. Under mutex_.
  size_t reader_ticks_;
  bool scan_due_;

  // ReaderSlot chunks, allocated on first use without mutex_ and freed with
  // the shard. Read by every probation pin or unpin and written only when a
  // chunk is installed, so they get lines of their own, apart from group 1
  // and from the members every insert writes (layout item 3).
  ALIGN_AS(CACHE_LINE_SIZE)
  std::array<std::atomic<ReaderSlotChunk*>, kReaderSlotChunks>
      reader_slot_chunks_{};
};

// S3FifoCache, the public Cache. The S3FifoCacheOptions comment in
// include/rocksdb/cache.h is the short user contract; this is its detail.
// - The probation budget, 12% of the charge the shard can give entries
//   (capacity less the metadata charge of the table and its ghost;
//   kProbationPercent, ProbationBudget), is fixed, not configurable.
// - An exiting thread, or a thread whose reader index is past the readers each
//   shard keeps a ReaderSlot for (kReaderSlotsPerChunk has the bound and when
//   a thread lands past it), credits its probation pins to a shard-wide pair
//   of atomics (slotless_pinned_) instead, still without the shard mutex; only
//   those threads write that cache line.
// - Unlike LRUCache: an entry holds at most 16383 references (kRefMask); beyond
//   that Lookup misses and Ref returns false. It cannot be the primary cache of
//   NewTieredCache, whose TieredCacheOptions::PrimaryCacheType offers only
//   LRUCache and HyperClockCache.
// - Entries the table cannot hold.
//   - Which: an entry is slotless (see Layout at S3FifoHandle: a total charge,
//     including the heap copy of a key that is not 16 bytes, above 4 GiB - 1,
//     or more than 255 distinct CacheItemHelpers in one cache), or finds no
//     free slot after eviction and growth (every slot held by an entry in the
//     table, a detached entry or a retired slot not yet reclaimed, and the
//     table at its reservation or without room for the growth's metadata
//     charge: under strict_capacity_limit, or for a growth step above 1/16 of
//     the capacity, such as one that doubles the ghost ring for small
//     entries).
//   - Retired slots: a slot comes back about two reclamation intervals after
//     it is retired, later behind an in-flight Lookup. While retired slots
//     wait and no slot is free, the table grows one charged home per insert,
//     up to kRetiredSlotRoom homes beyond the slots in use, if the growth fits
//     the capacity and keeps the table's metadata within 1/64 of it. A small
//     full table (large entries) would otherwise reclaim under the shard mutex
//     on many inserts. Beyond that room the missing slots wait for in-flight
//     Lookups (as behind a Lookup stalled inside its announcement), and the
//     entry is not cached until they come back (a reclaim wait, counted and
//     reported apart from a full table). The room stays until the table
//     empties, and its metadata lowers the largest entry the shard admits by
//     as much (at most about 11 KiB).
//   - Such an entry is not cached:
//       with a handle, not strict:  standalone (Lookup cannot find it; charged
//                                   until released), unless usage would wrap
//                                   (then MemoryLimit)
//       with a handle, strict:      standalone if it fits after eviction, else
//                                   MemoryLimit and *handle = nullptr
//       without a handle:           dropped, OK
//   - Admission check: usage + charge fits capacity after eviction; without
//     strict_capacity_limit, an insert with a handle only needs usage + charge
//     not to wrap. An overwrite that passes the admission check detaches the
//     old entry (OkOverwritten; OK if the insert's own eviction already took
//     it). One that fails it does not detach the old
//     entry, but eviction for the insert may still remove it if it is
//     unpinned. So under strict_capacity_limit no insert takes usage above
//     capacity (usage can still exceed it after a SetCapacity cut that pinned
//     or hot entries survive, or when the limit is turned on over capacity).
//     Without it, an entry larger than its whole shard, inserted with a
//     handle, evicts every other unpinned entry of the shard and is admitted
//     over capacity, as in LRUCache; usage stays there until the next insert
//     evicts it.
//   - Refused before eviction: under strict_capacity_limit, or without a
//     handle, an insert that would not fit even beside only the pinned
//     entries outside the table (detached or standalone) and the table's
//     metadata charge evicts nothing and is refused or dropped
//     (EvictionCannotMakeRoom). That includes an entry that fits only beside
//     a smaller table than the shrink after its own eviction could reach (see
//     EvictionCannotMakeRoom for why). Pinned entries still in the table are
//     not counted, as that would add a write to every hit, so an insert that
//     they leave no room for still evicts the unpinned entries before it is
//     refused or dropped, as in LRUCache.
//   - The aside walk's bound: without strict_capacity_limit, when nearly every
//     entry of a shard is pinned, each eviction call of an insert visits at
//     most kAsideReturnChunksPerEviction chunks of the aside list, which
//     bounds the time an insert holds the shard mutex. An unpinned entry
//     deeper in the list is evicted by a later insert (every fourth eviction
//     continues the walk by a chunk), and this one is dropped or admitted over
//     capacity as if none remained (Stats::aside_walks_cut_short counts it).
//     Under strict_capacity_limit the walk is not bounded.
// - Each shard's memory of evicted keys is sized from its slot table, 24 to 48
//   bytes per entry the table holds at its load factor, and charged with the
//   table under kFullChargeCacheMetadata unless charge_ghost_metadata is off
//   (see ghost_ring_). How many keys it remembers is bounded by
//   GhostCountBound, which leaves out the room for retired slots. The ring
//   and its charge still follow the whole table: the full room adds about
//   6 KiB of ring the bound leaves unused, and with the table's room about
//   17 KiB of metadata.
// - Not charged to capacity: one cache line per thread that has pinned or
//   unpinned a probation entry in the shard (a Lookup or lock-free Release
//   that changes a probation entry's refs from or to zero, including releasing
//   another thread's pin) or inserted with a handle there, for up to 8192
//   threads, allocated in chunks of 64 threads that also hold their folded
//   values (ReaderSlotChunk: 6 KiB with 64-byte cache lines, 10 KiB with
//   128-byte; building the cache, inserts without a handle and SetCapacity
//   allocate none). A shard's fold state is its installed chunks, whatever the
//   highest reader index: a chunk is chosen by the process-wide reader index,
//   which is reused, and a later thread with a high index adds only its own
//   chunk to each shard it uses. And process-wide, one cache line per thread
//   for the most threads that have used an S3FifoCache at the same time, kept
//   for the life of the process (ThreadReader, see s3fifo_cache.cc).
// - Reservation (see Reservation at S3FifoCacheShard): at least 2048 homes
//   (about 86 KiB) and at most about 2.7 MiB per shard, e.g. about 171 MiB for
//   the 64 shards the default num_shard_bits gives caches of 256 MiB to 8 GiB.
//   On Linux with the default overcommit setting a reservation costs address
//   space plus the pages the table has touched: about 10 KiB of touched
//   memory per shard from construction (transparent huge pages not set to
//   "always"), not charged to capacity, and more as the table grows (with
//   transparent huge pages set to "always" the kernel may back a touched
//   part with a 2 MiB page). On Windows it is committed up front,
//   under vm.overcommit_memory=2 it counts toward CommitLimit, and a 32-bit
//   process has only 2-4 GiB of address space in total.
// - SetCapacity changes neither the shard count nor the tables' reservations,
//   both set at construction (the default num_shard_bits from capacity alone,
//   DefaultShardBits). A cache that SetCapacity may raise a lot should be built
//   at its largest capacity and lowered: the reservations total at most about
//   capacity / 64 homes while shards are at least 128 KiB (below that, the
//   2048-home floor), so a raise past about 38x the construction capacity
//   leaves capacity unused (4 KiB entries: 4096 / 107, the table holding one
//   entry per 107 bytes of capacity at its load factor). Shards at the
//   65,532-home cap fill their table at a smaller raise: every shard of 4 MiB
//   or more, which includes every shard of a cache of 8 MiB or more with the
//   default num_shard_bits.
// - MakeSharedCache returns nullptr if a shard cannot reserve its table (for
//   example under vm.overcommit_memory=2, or with a limited address space such
//   as ulimit -v or a 32-bit process), or if ValidateS3FifoCacheOptions
//   rejects the options (its comment gives the rules). The automatic rule
//   picks at most 12 bits (kMaxDefaultShardBits).
// - GetPinnedUsage takes no shard lock, so it runs under whatever locks its
//   caller holds; see S3FifoCacheShard::GetPinnedUsage for its cost.
// - Opt-in, not the default block cache. Besides MakeSharedCache,
//   Cache::CreateFromString accepts "s3fifo_cache://capacity=<n>;..." with the
//   scalar fields of S3FifoCacheOptions except hash_seed (e.g.
//   block_cache={s3fifo_cache://capacity=1G;num_shard_bits=6}); hash_seed,
//   memory_allocator and secondary_cache can only be set in C++. The cases
//   that reject the string are listed once, above the s3fifo_cache:// branch
//   of Cache::CreateFromString (cache/cache.cc).
class S3FifoCache final : public ShardedCache<S3FifoCacheShard> {
 public:
  explicit S3FifoCache(const S3FifoCacheOptions& opts);
  const char* Name() const override { return "S3FifoCache"; }
  ObjectPtr Value(Handle* handle) override;
  size_t GetCharge(Handle* handle) const override;
  const CacheItemHelper* GetCacheItemHelper(Handle* handle) const override;

  void ApplyToHandle(
      Cache* cache, Handle* handle,
      const std::function<void(const Slice& key, ObjectPtr obj, size_t charge,
                               const CacheItemHelper* helper)>& callback)
      override;

  // Bounds of a shard's capacity when num_shard_bits is left at -1 (see
  // "Shard size" at the top of this file).
  static constexpr size_t kMinShardSize = size_t{4} << 20;
  static constexpr size_t kMaxShardSize = size_t{128} << 20;

  // The most bits the automatic rule picks (4096 shards: 512 GiB at
  // kMaxShardSize). A larger cache gets larger shards; ReportProblems then
  // recommends a num_shard_bits if their tables fill before their capacity.
  static constexpr int kMaxDefaultShardBits = 12;

  // num_shard_bits for a cache of this capacity when it is left at -1.
  static int DefaultShardBits(size_t capacity);

  // The num_shard_bits ReportProblems recommends to a cache of total_capacity
  // with current_bits whose tables filled, for a cache built at total_capacity:
  // the fewest bits from current_bits up (current_bits itself when the tables
  // were reserved for a smaller capacity before a SetCapacity raise), at most
  // 19 (MakeSharedCache rejects 20 or more) and keeping shards at least
  // 128 KiB, whose shards hold entries_needed together, each table sized for
  // its shard's share of total_capacity (below 4 MiB a shard's table shrinks
  // with it, see MaxLengthFor). Below 128 KiB the 2048-home floor's reservation
  // (about 86 KiB) and touched memory (about 10 KiB) are not small beside the
  // shard's capacity. Returns -1 when no such value exists, as for average
  // entries under about 107 bytes (5/3 x kMinAvgCharge), which only floor-sized
  // shards would hold.
  static int RecommendedShardBits(int current_bits, uint64_t total_capacity,
                                  uint64_t entries_needed);

  // Logs what limits the cache, evaluated from the shards' current state on
  // every call (as FixedHyperClockCache::ReportProblems does), so a call does
  // not depend on earlier ones: DBs that share one cache each log the full
  // picture from DBImpl::DumpStats.
  // - Capacity the shards cannot use because their tables are full: a shard
  //   counts when its table is at its reservation, its entries are at 95% or
  //   more of the load factor's limit, and its usage is below capacity. The
  //   line gives the share of the total capacity those shards leave unused,
  //   with a num_shard_bits that would avoid it (see RecommendedShardBits) or
  //   that none with shards of at least 128 KiB does (ERROR at 20% or more,
  //   WARN at 10%, INFO at 1%).
  // - Inserts not cached since the cache was created (running totals, so a
  //   line repeats at every later call): no free slot in a full table and a
  //   full helper registry at WARN (they point at num_shard_bits or misuse);
  //   no free slot while retired slots waited for in-flight Lookups at INFO
  //   (ordinary under load: steady lookup traffic adds to the count, and a
  //   sudden jump between reports can mean a stalled Lookup).
  void ReportProblems(const std::shared_ptr<Logger>& info_log) const override;

  // Whether any shard failed to reserve its slot table (see MakeSharedCache).
  bool ReservationFailed();

  // The shards' GetStats, summed.
  S3FifoCacheShard::Stats GetStats();

 private:
  // Shared with the shards, which may outlive this object's members: the
  // ShardedCache base destroys them after S3FifoCache's members.
  std::shared_ptr<S3FifoHelperRegistry> helpers_;
};

}  // namespace s3fifo_cache

using S3FifoCache = s3fifo_cache::S3FifoCache;
using S3FifoHandle = s3fifo_cache::S3FifoHandle;
using S3FifoCacheShard = s3fifo_cache::S3FifoCacheShard;
using S3FifoSlotGroup = s3fifo_cache::S3FifoSlotGroup;

// Returns the s3fifo_cache:// option fields. The map is built on first use, so
// it is ready even when called during another translation unit's static
// initialization.
const std::unordered_map<std::string, OptionTypeInfo>&
S3FifoCacheOptionsTypeInfo();

// Checks the option rules that both ways of building the cache apply.
// S3FifoCacheOptions::MakeSharedCache returns nullptr when the check fails, and
// Cache::CreateFromString returns its status (InvalidArgument naming the
// field). num_shard_bits must be negative (automatic) or 0 to 19, and capacity
// must not be above SIZE_MAX - (shards - 1), where each shard's
// ceil(capacity / shards) share would wrap. A capacity of 0 is rejected only by
// the string path, where it means the field was left out.
Status ValidateS3FifoCacheOptions(const S3FifoCacheOptions& opts);

}  // namespace ROCKSDB_NAMESPACE
