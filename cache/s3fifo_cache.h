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
#include <utility>
#include <vector>

#include "cache/sharded_cache.h"
#include "port/lang.h"
#include "port/likely.h"
#include "port/mmap.h"
#include "port/port.h"
#include "table/unique_id_impl.h"
#include "util/autovector.h"
#include "util/distributed_mutex.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {
namespace s3fifo_cache {

class S3FifoHelperRegistry;

// S3FifoCache: an opt-in block cache named for the S3-FIFO eviction policy
// (Yang et al., SOSP '23), with plain FIFO eviction here (see Eviction).
//
// Classes. S3FifoCache is the public Cache: as ShardedCache<S3FifoCacheShard>
// it hashes the key, picks a shard from the upper hash bits and forwards the
// call, keeping almost no state of its own. S3FifoCacheShard is one
// independent small cache (its table, FIFO queue, mutex and slot
// reclamation); all the logic is there. S3FifoHandle is one entry, stored in
// one 42-byte slot of its shard's table (three slots per 128-byte group); a
// Cache::Handle* points to it.
//
// Eviction: each shard evicts its oldest unpinned entry first. A Lookup does
// not change an entry's position.
//
// Locking: Lookup, Ref and a Release that neither erases nor frees take no
// lock, and neither do the usage and occupancy getters. Insert, Erase,
// eviction, SetCapacity and the bulk operations take the shard mutex.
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
// in the shard's FIFO queue. Three kinds are outside the queue:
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
// S3FifoCacheShard for the table, reclamation and the aside list.
//
// Where to read next:
// - S3FifoHandle (below): one entry, its states and the slot layout.
// - S3FifoCacheShard: the table, its growth, capacity and reservation, and
//   the aside list (aside_slot_).
// - "Epoch-based reclamation" in S3FifoCacheShard: when a slot is reused.
// - S3FifoCache: the entries the table cannot hold and the admission rules.
// - ThreadReader in s3fifo_cache.cc: per-thread reader state.

// S3FifoHandle: one entry, in one slot of its shard's table. It can be in
// these states:
// 1. Referenced externally AND in the slot table.
//    The entry stays in the FIFO queue. An eviction scan that meets it
//    moves it to the tail, so later scans do not re-walk it. In a mostly
//    pinned shard the scan sets it aside instead, until it is unpinned (see
//    aside_slot_).
//    (refs >= 1 && InCache())
// 2. Not referenced externally AND in the slot table.
//    In the FIFO queue, or still on the aside list until an eviction
//    returns it to the queue; evictable once in the queue.
//    (refs == 0 && InCache())
// 3. Referenced externally AND not in the slot table.
//    The entry is in neither the queue nor the slot table. It is freed
//    when refs drops to 0.
//    (refs >= 1 && !InCache())
// Unlike LRU, Lookup and Release never reorder the queue; only an eviction
// scan moves a pinned entry it meets to the tail. While refs > 0, public
// properties like value and helper must not change.
//
// Lookup, Ref and most Releases run without the shard lock, so refs and the
// in-cache bit share one atomic word (state). The bit changes only under the
// shard lock, in the same atomic operation that checks refs. Eviction claims an
// entry with a CAS that requires refs == 0 and clears state to 0, so no Lookup
// can pin it afterwards.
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
//   miss stays on that line. A hit also reads flags and the value: for the
//   slot at group position 1 those are on the group's second line.
// - The 2-byte atomics sit at even offsets, and every slot starts at an even
//   offset, so none straddles a line.
// - aside keeps a byte of its own; the last byte (offset 41) is padding.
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
  // kInCache. The top bit is reserved for a queue flag.
  std::atomic<uint16_t> state{0};
  static constexpr uint16_t kRefMask = (uint16_t{1} << 14) - 1;

  // Whether this entry is referenced by the hash table.
  static constexpr uint16_t kInCache = uint16_t{1} << 14;

  // First entry of the chain of home (slot index - kFirstSlot), the home whose
  // slot this is; 0 when that chain is empty (slot 0 is the queue's dummy
  // head and never holds an entry). It belongs to that home, not to the entry
  // stored in this slot. Written under the shard lock.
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
  // - the FIFO queue or the aside list, or the free list of unused slots:
  //   both links, written under the shard lock;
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

// A single shard of S3FifoCache.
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
// - Slot 0 is the dummy head of the FIFO queue (next: oldest, prev: newest);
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
// Capacity. Under kFullChargeCacheMetadata the slot table counts against
// capacity: 128/3 bytes per home the table has grown to (a 128-byte group holds
// three; the total is rounded up, see TableChargeFor), 171 bytes per shard at
// construction, growing with the entries (about 71 bytes per entry at the 3/5
// load factor) and shrinking back once the shard is emptied (by
// EraseUnRefEntries, by a capacity cut that evicts every entry, or at the next
// insert that finds it empty; an insert whose own eviction empties the shard
// cannot shrink past the evicted entries' slots, see EvictionCannotMakeRoom).
// A shard needs well over that much capacity to hold any entry.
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
// lands in slot 2. Before D, the table grows to 5 homes: home 0 splits into
// homes 0 and 4, moving B to home 4 without moving its slot. D finds home 1's
// slot taken by B and lands in slot 5. Inserting C grows the table twice, to
// 7 homes, and C takes its home's slot. The result:
//
//   slot  home part (head)   entry part
//    0    FIFO queue dummy head
//    1    home 0 -> slot 1   A
//    2    home 1 -> slot 5   B (a home-4 entry)
//    3    home 2 -> none     free
//    4    home 3 -> slot 4   C
//    5    home 4 -> slot 2   D (a home-1 entry)
//    6    home 5 -> none     free
//    7    home 6 -> none     free
//
//   FIFO queue: A -> B -> D -> C, in insertion order, unrelated to the slots.
class ALIGN_AS(CACHE_LINE_SIZE) S3FifoCacheShard final : public CacheShardBase {
 public:
  // NOTE: the eviction_callback ptr is saved, as it is assumed to be kept
  // alive in Cache. helpers is the cache's helper registry, shared by its
  // shards; a slot's helper index means something only in that registry.
  S3FifoCacheShard(size_t capacity, bool strict_capacity_limit,
                   bool use_adaptive_mutex,
                   CacheMetadataChargePolicy metadata_charge_policy,
                   MemoryAllocator* allocator,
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

  // Sets the capacity and evicts, by the policy, until usage fits or nothing
  // unpinned remains. The slot table cannot grow past its reservation, made
  // for the capacity at construction: raising capacity beyond what it holds
  // does not grow it, so once the table is full new keys also cause
  // occupancy eviction, as in HyperClockCache.
  void SetCapacity(size_t capacity);

  // Set the flag to reject insertion if the cache is full.
  void SetStrictCapacityLimit(bool strict_capacity_limit);

  // Like Cache methods, but with an extra "hash" parameter.
  // priority is ignored: FIFO has no priority pools.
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
  // A hit moves nothing.
  S3FifoHandle* Lookup(const Slice& key, HashCref hash,
                       const Cache::CacheItemHelper* helper,
                       Cache::CreateContext* create_context,
                       Cache::Priority priority, Statistics* stats);

  // Lookup takes no lock. Release and Ref take none either, unless Release
  // drops the last ref of an entry it must erase (erase_if_last_ref) or free
  // (detached or standalone). Being over capacity never makes a Release
  // erase, as in HyperClockCache: the next insert evicts. Inserts,
  // erases, eviction, SetCapacity and the bulk operations take mutex_; the
  // getters (GetUsage, GetPinnedUsage, GetOccupancyCount,
  // GetTableAddressCount) do not.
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
  // The FIFO queue. Walk it with TEST_Next.
  void TEST_GetFIFOList(S3FifoHandle** fifo);
  S3FifoHandle* TEST_Next(const S3FifoHandle* h) const { return Next(h); }

  // The slot index of h, counted from slot 0 (the FIFO queue's dummy head).
  size_t TEST_IndexOf(const S3FifoHandle* h) const { return IndexOf(h); }

  // Number of entries in the FIFO queue, for unit tests. Takes mutex_.
  size_t TEST_GetFIFOSize();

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

  // Test-only: lets a test hold the shard lock to show that hits never take
  // it.
  DMutex& TEST_GetMutex() const { return mutex_; }

  // Eviction and table counters, for tests and debugging. The first eleven
  // count since construction; the last two are taken now.
  struct Stats {
    // Entries evicted only to keep the table's load factor once it is at
    // its reservation (occupancy eviction: by new keys, not by charge).
    uint64_t occupancy_evictions = 0;

    // Pinned queue heads an eviction pass moved to the tail, including heads
    // whose claim CAS lost to a concurrent Lookup.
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

  // Prints the slot reservation (homes per shard); max_length_ is fixed at
  // construction, so no lock is needed.
  void AppendPrintableOptions(std::string& str) const;

  // Metadata charge of a table of `homes` homes: 128/3 bytes per home, the
  // share of a 128-byte group, rounded up for the whole table.
  static size_t TableChargeFor(size_t homes) {
    return (homes * sizeof(S3FifoSlotGroup) + S3FifoSlotGroup::kSlots - 1) /
           S3FifoSlotGroup::kSlots;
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

  // 65532 keeps the aside head (kFirstSlot + kMaxLength) below kNoLink
  // (checked by the static_assert below).
  static constexpr size_t kMaxLength = 65532;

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

  // Slot 0 is the queue dummy head; homes start at kFirstSlot.
  static constexpr uint16_t kFifoSlot = 0;
  static constexpr uint16_t kFirstSlot = 1;
  static_assert(kFirstSlot + kMaxLength < kNoLink,
                "the aside head, the highest slot index, is below kNoLink");

  // Homes the table starts with and the load factor it grows at: more entries
  // in the table (occupancy_) than kGrowNumerator / kGrowDenominator of the
  // homes grows the table by one home, until max_length_. A table out of free
  // slots because entries erased or overwritten while pinned hold them (with
  // the entries the insert itself just evicted, when no Lookup holds back
  // reclamation) also grows; one out of free slots because retired slots wait
  // for reclamation grows only by a bounded room (GrowForRetiredSlots).
  // kInitialLength = 4 keeps an empty shard's table charge at 171 bytes (see
  // Capacity in the class comment); 3/5 is AutoHyperClockCache's load factor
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

  // The FIFO queue: oldest at the head, newest at the tail. It contains all
  // in-cache items, pinned and unpinned, except those set aside.
  S3FifoHandle* fifo() const { return Slot(kFifoSlot); }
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
  size_t GetTableMetaCharge() const;

  // Metadata charge of the next growth step a new key's insert would take (one
  // home), or 0 for an overwrite, a table that need not grow, or uncharged
  // metadata. Called once per step.
  size_t TableGrowthChargeOnInsert(const Slice& key, HashCref hash) const;

  // The metadata charge of one more home: 42 or 43 bytes (128/3 per home,
  // see TableChargeFor), or 0 when metadata is not charged.
  size_t HomeCharge() const;

  // Whether the table has grown past the length an empty table shrinks to.
  bool TableAboveInitialLength() const {
    return used_length_ > std::min(kInitialLength, max_length_);
  }

  // Insert an item into the hash table and append it to the FIFO queue.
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

  // Unlinks e from the queue or the aside list.
  void FIFO_Remove(S3FifoHandle* e);

  // Links e at the tail of the FIFO queue; neither function touches state.
  void FIFO_Append(S3FifoHandle* e);

  // FIFO_Append for either list: the FIFO queue or the aside list.
  void LinkAtTail(S3FifoHandle* queue, S3FifoHandle* e);

  // Moves a linked entry to the tail of queue (the FIFO queue or aside)
  // without changing any charge.
  void MoveToTail(S3FifoHandle* e, S3FifoHandle* queue);

  // Checks up to kAsideChecksPerEviction entries at the head of the aside
  // list: an unpinned one returns to the tail of the FIFO queue, a pinned
  // one to the aside tail.
  void ReturnUnpinnedAside();

  // Visits up to kAsideReturnChunk entries at the head of the aside list,
  // like ReturnUnpinnedAside, and no more than aside_walk_left_.
  void ReturnUnpinnedAsideChunk();

  // Counts one visit of the aside head against aside_walk_left_ and
  // aside_owed_.
  void CountAsideVisit();

  // Moves a linked, pinned entry to the aside tail.
  void SetAside(S3FifoHandle* e);

  // Release's slow path for the last ref, when the entry must be erased or
  // freed. Takes mutex_ itself, so the caller must not hold it.
  bool ReleaseLastRefSlow(S3FifoHandle* e, bool erase_if_last_ref);

  // Erase or overwrite: clears kInCache in one step, unlinks e from the
  // queue and the table. Returns true when no ref held it, so the
  // caller frees it; otherwise it stays charged until its last Release.
  bool Detach(S3FifoHandle* e);

  // Under mutex_: removes a claimed or detached entry from the table.
  void RemoveFromTable(S3FifoHandle* e);

  // Pinned entries one pass over the queue rotates (moves to the tail)
  // before it sets the next ones aside. A pass meets each pinned entry once,
  // and this is far more than a shard normally has pinned at once, so only
  // a mostly pinned shard sets entries aside.
  static constexpr size_t kPinnedRotationsPerPass = 64;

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

  // Free some space following strict FIFO policy until enough space
  // to hold (usage_ + charge) is freed, no unpinned entry remains or,
  // without strict_capacity_limit, the unpinned entries left are on the aside
  // list beyond the walk's bound (AsideChunkLimit; see the S3FifoCache
  // comment).
  // Pinned entries the scan meets move to the tail, so long-lived pins
  // are not re-walked by every eviction. Terminates even if everything is
  // pinned.
  // This function is not thread safe - it needs to be executed while
  // holding the mutex_.
  // aside_chunks bounds the aside walk (AsideChunkLimit(), or SIZE_MAX for a
  // shrink).
  void EvictFromFIFO(size_t charge, autovector<S3FifoHandle*>* deleted,
                     size_t aside_chunks);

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
  // short owes entries (aside_owed_), then one EvictFromQueue pass. If
  // that falls short, aside entries are returned kAsideReturnChunk at a time,
  // with a pass after each chunk, until data is Done, the walk has visited
  // every aside entry present when it began (possibly in an earlier call), or
  // data->aside_chunks chunks were returned. May return with data not Done.
  void EvictNeed(EvictionData* data, autovector<S3FifoHandle*>* deleted);

  // Under mutex_: takes a claimed entry out of the table and the usage, and
  // records it in data and deleted.
  void EvictClaimed(S3FifoHandle* e, EvictionData* data,
                    autovector<S3FifoHandle*>* deleted);

  // One sweep over the queue from the head: unpinned entries are evicted,
  // pinned entries move to the tail, so long-lived pins are not re-walked
  // by every eviction, or aside once the pass has rotated
  // kPinnedRotationsPerPass of them. Stops once data is Done. Not thread
  // safe - call with mutex_ held.
  void EvictFromQueue(EvictionData* data, autovector<S3FifoHandle*>* deleted);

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

  // Called by each insert and erase. Every kReclaimInterval calls, stamps
  // queued slots and applies the last reader scan; once per
  // ReaderWorkInterval() calls it also asks for a new scan. Returns whether the
  // caller must scan the readers (ScanReaders) once it has released mutex_: the
  // scan's cost grows with the threads in the process, so this regular scan is
  // kept out of the lock. Reclaim, on an insert that finds no free slot beyond
  // GrowForRetiredSlots' room, in EvictionCannotMakeRoom and in
  // ShrinkTableIfEmpty, still scans under mutex_.
  // Needs mutex_. Heap keys of reclaimed slots are added to heap_keys, for the
  // caller to free after releasing mutex_.
  bool MaybeReclaim(std::vector<S3FifoHandle::HeapKey*>* heap_keys);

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
  // mutex_ and write only the slot (state) and the caller's ThreadReader;
  // the last Release of an aside entry also sets aside_unpinned_, and
  // pending_ and scan_result_ are written without mutex_ too. What hits read
  // sits on lines that no hit writes:
  // 1. Rarely written: by SetCapacity, SetStrictCapacityLimit, a growth or
  //    shrink step and an epoch advance (inside some inserts, erases,
  //    EraseUnRefEntries and SetCapacity): from capacity_ through slots_base_.
  //    Hits read only epoch_, length_info_ and slots_base_ from this group;
  //    capacity_ and strict_capacity_limit_ are here because they are rarely
  //    written, not because hits read them.
  // 2. Written by every insert, mostly under mutex_: from usage_ on.
  // The slots are in their own mapping.

  // Set by the constructor's SetCapacity call.
  LockedSize capacity_;

  // Whether to reject insertion if cache reaches its full capacity.
  bool strict_capacity_limit_;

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

  // Homes in use (kFirstSlot + used_length_ slots), and the most there can
  // be. In this file a table's length is its number of homes (used_length_,
  // max_length_, kMinMaxLength, MaxLengthFor).
  size_t used_length_;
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

  // Charge of referenced entries outside the table: detached by Erase or
  // overwrite while pinned, or standalone.
  LockedSize detached_pinned_usage_;

  // Entries erased or overwritten while pinned that still hold their slots
  // (detached, not standalone), until their last Release. They leave
  // occupancy_ but not the table. Under mutex_.
  LockedSize detached_slots_;

  // The aside walk in one place (the members below and EvictNeed have the
  // details). A pass over the FIFO queue that meets a pinned entry after
  // rotating kPinnedRotationsPerPass others sets it aside: still in the table
  // and charged, but off the queue. Its last Release sets aside_unpinned_.
  //
  //   state    event in an eviction call (EvictNeed)        next state
  //   -------  -------------------------------------------  ------------------
  //   any      aside_unpinned_ taken                        walking: left =
  //                                                         every aside entry
  //   walking  the queue pass falls short: return a chunk   walking; idle at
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

  // Aside list: pinned entries an eviction pass met after rotating
  // kPinnedRotationsPerPass others, so that a mostly pinned shard is not
  // re-walked by every insert. An aside entry is still in the table and
  // charged as before; ReturnUnpinnedAside relinks it into the FIFO queue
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
};

// S3FifoCache, the public Cache. The S3FifoCacheOptions comment in
// include/rocksdb/cache.h is the short user contract; this is its detail.
// - A Lookup neither promotes an entry nor protects it from a scan (see
//   Eviction at the top of this file).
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
//     table at its reservation or, under strict_capacity_limit, without room
//     for the growth's metadata charge).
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
//     old entry (OkOverwritten). One that fails it does not detach the old
//     entry, but eviction for the insert may still remove it if it is
//     unpinned. So under strict_capacity_limit no insert takes usage above
//     capacity (usage can still exceed it after a SetCapacity cut that pinned
//     entries survive, or when the limit is turned on over capacity). Without
//     it, an entry larger than its whole shard, inserted with a handle, evicts
//     every other unpinned entry of the shard and is admitted over capacity,
//     as in LRUCache; usage stays there until the next insert evicts it.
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
// - Not charged to capacity: process-wide, one cache line per thread for the
//   most threads that have used an S3FifoCache at the same time, kept for the
//   life of the process (ThreadReader, see s3fifo_cache.cc).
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
//   as ulimit -v or a 32-bit process), for num_shard_bits of 20 or more, or
//   when the capacity's per-shard share would wrap (capacity above
//   SIZE_MAX - (shards - 1)). The automatic rule picks at most 12 bits
//   (kMaxDefaultShardBits).
// - GetPinnedUsage takes no shard lock, so it runs under whatever locks its
//   caller holds; see S3FifoCacheShard::GetPinnedUsage for its cost.
// - Opt-in: reached only by constructing it (MakeSharedCache); no option string
//   or tool selects it, and it is not the default block cache.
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

}  // namespace ROCKSDB_NAMESPACE
