//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "cache/s3fifo_cache.h"

#include <algorithm>
#include <atomic>
#ifndef OS_WIN
#include <pthread.h>
#endif
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "cache/lru_cache.h"
#include "port/port.h"
#include "rocksdb/cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/table.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "util/random.h"
#include "util/thread_local.h"

namespace ROCKSDB_NAMESPACE {

namespace {
// Secondary-compatible helper whose create callback must never fire: the
// shard performs primary-only lookup and ignores promotion parameters.
Status DummyCreate(const Slice& /*data*/, CompressionType /*type*/,
                   CacheTier /*source*/, Cache::CreateContext* /*context*/,
                   MemoryAllocator* /*allocator*/,
                   Cache::ObjectPtr* /*out_obj*/, size_t* /*out_charge*/) {
  ADD_FAILURE() << "CreateCallback must not be called without secondary cache";
  return Status::NotSupported();
}
size_t DummySize(Cache::ObjectPtr /*obj*/) { return 0; }
Status DummySaveTo(Cache::ObjectPtr /*from_obj*/, size_t /*from_offset*/,
                   size_t /*length*/, char* /*out_buf*/) {
  return Status::OK();
}
// NOTE: no global secondary-compatible helper: its constructor reads the
// without_secondary_compat pointee, which would be an initialization-order
// fiasco against kNoopCacheItemHelper from another TU. Tests build it
// locally instead.

// How long a test waits for an event it expects before failing instead of
// hanging. Several minutes (repo CLAUDE.md), since CI machines can stall; a
// passing test returns as soon as the event happens.
constexpr auto kExpectedEventTimeout = std::chrono::minutes(5);

// Starts fn on *t and returns whether it finished within
// kExpectedEventTimeout, waiting on a future rather than spinning. The caller
// joins *t (after releasing whatever fn may be blocked on).
bool FinishesBeforeTimeout(const std::function<void()>& fn, port::Thread* t) {
  auto done = std::make_shared<std::promise<void>>();
  std::future<void> finished = done->get_future();
  *t = port::Thread([fn, done] {
    fn();
    done->set_value();
  });
  return finished.wait_for(kExpectedEventTimeout) == std::future_status::ready;
}

// S3FifoCacheOptions has no positional constructor; tests set the fields.
S3FifoCacheOptions TestS3FifoOptions(size_t capacity, int num_shard_bits,
                                     bool strict_capacity_limit,
                                     CacheMetadataChargePolicy policy) {
  S3FifoCacheOptions opts;
  opts.capacity = capacity;
  opts.num_shard_bits = num_shard_bits;
  opts.strict_capacity_limit = strict_capacity_limit;
  opts.metadata_charge_policy = policy;
  return opts;
}

// Records the level and formatted text of every log line that names
// S3FifoCache.
class S3FifoLogRecorder : public Logger {
 public:
  using Logger::Logv;
  void Logv(const InfoLogLevel level, const char* format, va_list ap) override {
    if (std::strstr(format, "S3FifoCache") != nullptr) {
      char buf[1024];
      vsnprintf(buf, sizeof(buf), format, ap);
      lines_.emplace_back(level, buf);
    }
  }
  // Lines logged since the last call.
  std::vector<std::pair<InfoLogLevel, std::string>> Pop() {
    std::vector<std::pair<InfoLogLevel, std::string>> out;
    out.swap(lines_);
    return out;
  }

 private:
  std::vector<std::pair<InfoLogLevel, std::string>> lines_;
};
}  // namespace

// Most tests drive a single S3FifoCacheShard, built in place by NewCache
// and held in cache_ (named for the cache it stands in for); tests of the
// public Cache interface build their own S3FifoCache.
class S3FifoCacheTest : public testing::Test {
 public:
  S3FifoCacheTest() = default;
  ~S3FifoCacheTest() override { DeleteCache(); }

  void DeleteCache() {
    if (cache_ != nullptr) {
      cache_->~S3FifoCacheShard();
      port::cacheline_aligned_free(cache_);
      cache_ = nullptr;
    }
  }

  void NewCache(size_t capacity, bool strict_capacity_limit = false,
                CacheMetadataChargePolicy metadata_charge_policy =
                    kDontChargeCacheMetadata,
                bool charge_ghost_metadata = true) {
    DeleteCache();
    cache_ = static_cast<S3FifoCacheShard*>(
        port::cacheline_aligned_alloc(sizeof(S3FifoCacheShard)));
    new (cache_) S3FifoCacheShard(
        capacity, strict_capacity_limit, kDefaultToAdaptiveMutex,
        metadata_charge_policy, charge_ghost_metadata, /*allocator*/ nullptr,
        &eviction_callback_,
        std::make_shared<s3fifo_cache::S3FifoHelperRegistry>());
  }

  Status Insert(const std::string& key, size_t charge = 1,
                S3FifoHandle** handle = nullptr,
                Cache::Priority priority = Cache::Priority::LOW) {
    return cache_->Insert(key, S3FifoCacheShard::ComputeHash(key, 0),
                          nullptr /*value*/, &kNoopCacheItemHelper, charge,
                          handle, priority);
  }

  S3FifoHandle* Lookup(const std::string& key) {
    return cache_->Lookup(key, S3FifoCacheShard::ComputeHash(key, 0), nullptr,
                          nullptr, Cache::Priority::LOW, nullptr);
  }

  // Whether key is cached: a Lookup whose handle is released at once. It is a
  // hit like any other (it raises the entry's freq), so checking a probation
  // entry this way can get it promoted instead of evicted.
  bool LookupBool(const std::string& key) {
    S3FifoHandle* handle = Lookup(key);
    if (handle) {
      cache_->Release(handle, true /*useful*/, false /*erase*/);
      return true;
    }
    return false;
  }

  void HitNTimes(const std::string& key, int times) {
    for (int i = 0; i < times; i++) {
      S3FifoHandle* h = Lookup(key);
      ASSERT_NE(nullptr, h);
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  }

  // Presence probe that performs no Lookup, so it never credits frequency.
  bool ContainsForTest(const std::string& key) {
    bool found = false;
    size_t state = 0;
    while (state != SIZE_MAX) {
      cache_->ApplyToSomeEntries(
          [&](const Slice& k, Cache::ObjectPtr /*value*/, size_t /*charge*/,
              const Cache::CacheItemHelper* /*helper*/) {
            if (k.ToString() == key) {
              found = true;
            }
          },
          /*average_entries_per_lock*/ 1000, &state);
    }
    return found;
  }

  // Drives resident second-chance laps around "k" and returns the number of
  // resident evictions before "k" itself is evicted. Everything travels the
  // public path. Fillers reach resident through pressure promotion: they are
  // hit twice, then an over-budget probation sweep promotes them while a
  // cold sacrificial entry covers the eviction. Resident holds exactly 10
  // entries whenever a round applies pressure, so the hand visits k once per
  // 9 evictions, and a counter of n means exactly 9n evictions before k.
  // Capacity is 11, so a refill (filler plus sacrificial) stages without
  // pressure. Each round's trigger has charge 2 and probation is empty, so
  // the probation pass frees nothing and resident covers exactly one
  // charge-1 eviction. Rounds are capped, so a broken termination bound
  // fails instead of hanging.
  int CountEvictionsBeforeK(int hits) {
    NewCache(/*capacity*/ 11);
    EXPECT_OK(Insert("k"));
    HitNTimes("k", 2);
    for (int i = 0; i < 9; i++) {
      std::string y = "y" + std::to_string(i);
      EXPECT_OK(Insert(y));
      HitNTimes(y, 2);
    }
    EXPECT_OK(Insert("s"));
    // Promotes k and y0..y8, evicts s: resident holds k plus 9 cold.
    EXPECT_OK(Insert("t"));
    Erase("t");
    HitNTimes("k", hits);
    int evicted = 0;
    int next_filler = 9;
    for (int round = 0; round < 40; round++) {
      std::string l = "l" + std::to_string(round);
      EXPECT_OK(Insert(l, /*charge*/ 2));
      if (!ContainsForTest("k")) {
        break;
      }
      Erase(l);
      evicted++;
      // Restore resident to 10 without disturbing it: the sweep promotes
      // the filler and spends the sacrificial.
      std::string y = "y" + std::to_string(next_filler++);
      EXPECT_OK(Insert(y));
      HitNTimes(y, 2);
      EXPECT_OK(Insert("s" + std::to_string(round)));
      std::string t = "t" + std::to_string(round);
      EXPECT_OK(Insert(t));
      Erase(t);
    }
    EXPECT_FALSE(ContainsForTest("k"));
    return evicted;
  }

  void Erase(const std::string& key) {
    cache_->Erase(key, S3FifoCacheShard::ComputeHash(key, 0));
  }

  // Whether key is linked in probation. Performs no Lookup. Like
  // ValidateProbationList, it needs keys that are not 16 bytes long.
  bool InProbationForTest(const std::string& key) {
    S3FifoHandle* fifo;
    cache_->TEST_GetProbationList(&fifo);
    for (S3FifoHandle* h = cache_->TEST_Next(fifo); h != fifo;
         h = cache_->TEST_Next(h)) {
      if (h->key().ToString() == key) {
        return true;
      }
    }
    return false;
  }

  // Probation's charge, and the part of it no handle pins, from a walk of
  // the queue (to check the counters against).
  struct ProbationWalk {
    size_t charge = 0;
    size_t unpinned = 0;
  };
  ProbationWalk WalkProbation() {
    ProbationWalk walk;
    S3FifoHandle* fifo;
    cache_->TEST_GetProbationList(&fifo);
    for (S3FifoHandle* h = cache_->TEST_Next(fifo); h != fifo;
         h = cache_->TEST_Next(h)) {
      walk.charge += h->TotalCharge();
      if (!h->HasRefs()) {
        walk.unpinned += h->TotalCharge();
      }
    }
    return walk;
  }

  // Capacity 100: big (80, hit twice) is promoted to resident by the probation
  // pass of the last insert, which also evicts p0; probation holds p1..p19
  // and t (20, against a budget of 12).
  void PromoteBigOverFullProbation() {
    NewCache(/*capacity*/ 100);
    ASSERT_OK(Insert("big", /*charge*/ 80));
    HitNTimes("big", 2);
    for (int i = 0; i < 20; ++i) {
      ASSERT_OK(Insert("p" + std::to_string(i)));
    }
    ASSERT_OK(Insert("t"));
    ASSERT_FALSE(InProbationForTest("big"));
  }

  void InsertN(const std::string& prefix, int n) {
    for (int i = 0; i < n; i++) {
      ASSERT_OK(Insert(prefix + std::to_string(i)));
    }
  }

  // Keys from oldest to newest. It reads keys with S3FifoHandle::key(), so
  // it needs keys that are not 16 bytes long.
  void ValidateProbationList(const std::vector<std::string>& keys) {
    S3FifoHandle* fifo;
    cache_->TEST_GetProbationList(&fifo);
    S3FifoHandle* iter = cache_->TEST_Next(fifo);
    for (const auto& key : keys) {
      ASSERT_NE(fifo, iter);
      ASSERT_EQ(key, iter->key().ToString());
      iter = cache_->TEST_Next(iter);
    }
    ASSERT_EQ(fifo, iter);
  }

  S3FifoCacheShard* cache_ = nullptr;
  Cache::EvictionCallback eviction_callback_;
};

// Oldest unpinned entry is evicted first.
TEST_F(S3FifoCacheTest, FifoOrderEvictsOldest) {
  NewCache(/*capacity*/ 3);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  ValidateProbationList({"a", "b", "c"});
  EXPECT_OK(Insert("d"));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  ValidateProbationList({"b", "c", "d"});
  EXPECT_OK(Insert("e"));
  EXPECT_FALSE(LookupBool("b"));
  ValidateProbationList({"c", "d", "e"});
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetOccupancyCount());
}

// One hit (below kPromoteThreshold) neither reorders nor protects a probation
// entry.
TEST_F(S3FifoCacheTest, LookupDoesNotReorder) {
  NewCache(/*capacity*/ 3);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  EXPECT_TRUE(LookupBool("a"));
  ValidateProbationList({"a", "b", "c"});
  EXPECT_OK(Insert("d"));
  EXPECT_FALSE(LookupBool("a"));
  ValidateProbationList({"b", "c", "d"});
}

// A pin/release cycle does not change insertion position.
TEST_F(S3FifoCacheTest, ReleaseDoesNotReorder) {
  NewCache(/*capacity*/ 3);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  S3FifoHandle* h = Lookup("b");
  ASSERT_NE(nullptr, h);
  EXPECT_FALSE(cache_->Release(h, true, false));
  ValidateProbationList({"a", "b", "c"});
  EXPECT_OK(Insert("d"));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
}

// A pinned entry survives eviction pressure; the next unpinned goes.
TEST_F(S3FifoCacheTest, PinnedEntriesSurviveEviction) {
  NewCache(/*capacity*/ 3);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  S3FifoHandle* pinned = Lookup("a");
  ASSERT_NE(nullptr, pinned);
  EXPECT_OK(Insert("d"));
  EXPECT_TRUE(LookupBool("a"));
  EXPECT_FALSE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_FALSE(cache_->Release(pinned, true, false));
  // The scan that evicted b moved pinned a behind it.
  ValidateProbationList({"c", "a", "d"});
}

// A pinned entry the eviction scan meets moves to the tail, so the next
// eviction starts at an unpinned entry instead of re-walking the pins.
TEST_F(S3FifoCacheTest, PinnedEntriesMoveBehindTheScan) {
  NewCache(/*capacity*/ 5);
  S3FifoHandle* p1 = nullptr;
  S3FifoHandle* p2 = nullptr;
  EXPECT_OK(Insert("p1", 1, &p1));
  EXPECT_OK(Insert("p2", 1, &p2));
  EXPECT_OK(Insert("c0"));
  EXPECT_OK(Insert("c1"));
  EXPECT_OK(Insert("c2"));
  EXPECT_OK(Insert("d"));
  ValidateProbationList({"c1", "c2", "p1", "p2", "d"});
  EXPECT_OK(Insert("e"));
  ValidateProbationList({"c2", "p1", "p2", "d", "e"});
  EXPECT_FALSE(cache_->Release(p1, true, false));
  EXPECT_FALSE(cache_->Release(p2, true, false));
}

// Eviction skips over multiple pinned entries and keeps scanning.
TEST_F(S3FifoCacheTest, EvictionSkipsMultiplePinned) {
  NewCache(/*capacity*/ 4);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  EXPECT_OK(Insert("d"));
  S3FifoHandle* pa = Lookup("a");
  S3FifoHandle* pb = Lookup("b");
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  EXPECT_OK(Insert("e"));
  EXPECT_OK(Insert("f"));
  EXPECT_TRUE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_FALSE(LookupBool("c"));
  EXPECT_FALSE(LookupBool("d"));
  EXPECT_TRUE(LookupBool("e"));
  EXPECT_TRUE(LookupBool("f"));
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  ValidateProbationList({"a", "b", "e", "f"});
}

// An all-pinned shard evicts nothing and terminates.
TEST_F(S3FifoCacheTest, AllPinnedEvictsNothing) {
  NewCache(/*capacity*/ 2);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  S3FifoHandle* pa = Lookup("a");
  S3FifoHandle* pb = Lookup("b");
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  // Non-strict insert without a handle is dropped but returns OK.
  EXPECT_OK(Insert("c"));
  EXPECT_FALSE(LookupBool("c"));
  EXPECT_EQ(2, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetOccupancyCount());
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  EXPECT_TRUE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
}

// Non-strict insert with a handle over a fully-pinned shard exceeds
// capacity rather than evicting.
TEST_F(S3FifoCacheTest, AllPinnedInsertWithHandleExceedsCapacity) {
  NewCache(/*capacity*/ 2);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  S3FifoHandle* pa = Lookup("a");
  S3FifoHandle* pb = Lookup("b");
  S3FifoHandle* pc = nullptr;
  EXPECT_OK(Insert("c", /*charge*/ 1, &pc));
  ASSERT_NE(nullptr, pc);
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  // Releasing does not erase, even over capacity (as in HyperClockCache):
  // the next insert evicts the oldest.
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  EXPECT_FALSE(cache_->Release(pc, true, false));
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_OK(Insert("d"));
  EXPECT_EQ(2, cache_->GetUsage());
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_FALSE(ContainsForTest("b"));
  EXPECT_TRUE(ContainsForTest("c"));
  EXPECT_TRUE(ContainsForTest("d"));
}

// Usage and pinned usage stay exact across pin, ref, release, erase.
TEST_F(S3FifoCacheTest, VariableChargeAccounting) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 3));
  EXPECT_OK(Insert("b", /*charge*/ 5));
  EXPECT_EQ(8, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  S3FifoHandle* h = Lookup("a");
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Ref(h));
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_EQ(8, cache_->GetUsage());
  Erase("b");
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(1, cache_->GetOccupancyCount());
}

// A single large oldest entry can cover the whole deficit.
TEST_F(S3FifoCacheTest, MixedChargesSingleVictim) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 6));
  EXPECT_OK(Insert("b", /*charge*/ 2));
  EXPECT_OK(Insert("c", /*charge*/ 2));
  EXPECT_OK(Insert("d", /*charge*/ 5));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_EQ(9, cache_->GetUsage());
  ValidateProbationList({"b", "c", "d"});
}

// Eviction takes as many oldest entries as needed.
TEST_F(S3FifoCacheTest, MixedChargesMultiVictim) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 2));
  EXPECT_OK(Insert("b", /*charge*/ 2));
  EXPECT_OK(Insert("c", /*charge*/ 2));
  EXPECT_OK(Insert("d", /*charge*/ 2));
  EXPECT_OK(Insert("e", /*charge*/ 6));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_FALSE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_TRUE(LookupBool("e"));
  EXPECT_EQ(10, cache_->GetUsage());
  ValidateProbationList({"c", "d", "e"});
}

// Overwrite reports OkOverwritten and replaces charge.
TEST_F(S3FifoCacheTest, OverwriteUnpinned) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 2));
  Status s = Insert("a", /*charge*/ 5);
  EXPECT_TRUE(s.IsOkOverwritten());
  EXPECT_EQ(5, cache_->GetUsage());
  EXPECT_EQ(1, cache_->GetOccupancyCount());
  S3FifoHandle* h = Lookup("a");
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(5, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_FALSE(cache_->Release(h, true, false));
}

// Overwriting a pinned entry keeps the old charge until release.
TEST_F(S3FifoCacheTest, OverwritePinnedKeepsOldCharged) {
  NewCache(/*capacity*/ 10);
  S3FifoHandle* old = nullptr;
  EXPECT_OK(Insert("a", /*charge*/ 2, &old));
  ASSERT_NE(nullptr, old);
  Status s = Insert("a", /*charge*/ 5);
  EXPECT_TRUE(s.IsOkOverwritten());
  EXPECT_EQ(7, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetPinnedUsage());
  EXPECT_EQ(1, cache_->GetOccupancyCount());
  S3FifoHandle* cur = Lookup("a");
  ASSERT_NE(nullptr, cur);
  EXPECT_EQ(5, cur->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(7, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Release(old, true, false));
  EXPECT_EQ(5, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(cur, true, false));
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// GetStats counts pinned rotations and set-asides, occupancy evictions and
// standalone entries for a full table, and reports the aside list and the
// reclamation backlog.
TEST_F(S3FifoCacheTest, StatsCountEvictionEvents) {
  NewCache(/*capacity*/ 200);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 200; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p199 aside; x is dropped.
  ASSERT_OK(Insert("x"));
  S3FifoCacheShard::Stats stats = cache_->GetStats();
  EXPECT_EQ(64, stats.pinned_rotations);
  EXPECT_EQ(136, stats.set_aside);
  EXPECT_EQ(136, stats.aside_entries);
  EXPECT_EQ(0, stats.occupancy_evictions);
  EXPECT_EQ(0, stats.table_full_standalone);
  for (S3FifoHandle* h : pinned) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }

  // 64 KiB reserves 2048 homes: past about 1228 entries, new keys cause
  // occupancy eviction. The evicted slots wait in limbo or on the pending list.
  NewCache(/*capacity*/ 64 << 10);
  for (int i = 0; i < 5000; ++i) {
    ASSERT_OK(Insert("k" + std::to_string(i)));
  }
  stats = cache_->GetStats();
  EXPECT_EQ(5000 - cache_->GetOccupancyCount(), stats.occupancy_evictions);
  EXPECT_EQ(0, stats.table_full_standalone);
  EXPECT_LE(stats.limbo_slots, stats.occupancy_evictions);

  // Every slot pinned: the next insert with a handle gets a standalone entry.
  NewCache(/*capacity*/ 64 << 10);
  pinned.clear();
  for (int i = 0; i < 2048; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("q" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  S3FifoHandle* extra = nullptr;
  ASSERT_OK(Insert("extra", /*charge*/ 1, &extra));
  ASSERT_NE(nullptr, extra);
  EXPECT_TRUE(extra->IsStandalone());
  EXPECT_EQ(1, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(extra, true, false));
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
}

// GetStats counts probation victims that were never hit; an entry hit once
// is still evicted from probation but not counted, and a promoted entry
// leaves probation without being evicted.
TEST_F(S3FifoCacheTest, StatsCountEvictionsWithoutHit) {
  NewCache(/*capacity*/ 3);
  ASSERT_OK(Insert("a"));
  ASSERT_OK(Insert("b"));
  ASSERT_OK(Insert("c"));
  EXPECT_TRUE(LookupBool("b"));  // freq 1: evicted, but was hit.
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("c"));  // freq 2: promoted once it is the head.
  // Evicts a (never hit) and then b (hit once); c (freq 2) stays in
  // probation, ahead of d and e.
  ASSERT_OK(Insert("d"));
  ASSERT_OK(Insert("e"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_FALSE(ContainsForTest("b"));
  ValidateProbationList({"c", "d", "e"});
  EXPECT_EQ(1, cache_->GetStats().evicted_without_hit);
  // c is now the probation head: it is promoted, which is not counted, and
  // then d (never hit) is evicted, which is.
  ASSERT_OK(Insert("f"));
  EXPECT_TRUE(ContainsForTest("c"));
  EXPECT_FALSE(InProbationForTest("c"));
  EXPECT_FALSE(ContainsForTest("d"));
  ValidateProbationList({"e", "f"});
  EXPECT_EQ(2, cache_->GetStats().evicted_without_hit);
}

// Standalone entries are unfindable but charged.
TEST_F(S3FifoCacheTest, CreateStandaloneCharged) {
  NewCache(/*capacity*/ 10);
  S3FifoHandle* h = cache_->CreateStandalone(
      "s", kNullUniqueId64x2, nullptr, &kNoopCacheItemHelper, /*charge*/ 4,
      /*allow_uncharged*/ false);
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(nullptr, Lookup("s"));
  EXPECT_EQ(4, cache_->GetUsage());
  EXPECT_EQ(4, cache_->GetPinnedUsage());
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(0, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// Strict + no room + allow_uncharged creates a zero-charge entry.
TEST_F(S3FifoCacheTest, CreateStandaloneUnchargedAllowed) {
  NewCache(/*capacity*/ 5, /*strict*/ true);
  S3FifoHandle* pinned = nullptr;
  EXPECT_OK(Insert("a", /*charge*/ 5, &pinned));
  ASSERT_NE(nullptr, pinned);
  S3FifoHandle* h = cache_->CreateStandalone(
      "s", kNullUniqueId64x2, nullptr, &kNoopCacheItemHelper, /*charge*/ 3,
      /*allow_uncharged*/ true);
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(0, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(5, cache_->GetUsage());
  EXPECT_EQ(5, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(5, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(pinned, true, false));
  EXPECT_EQ(5, cache_->GetUsage());
}

// An uncharged standalone entry reports no charge even when its key is kept
// on the heap and metadata is charged: its total charge is 0, and the heap
// key's metadata must not be subtracted from it.
TEST_F(S3FifoCacheTest, CreateStandaloneUnchargedHeapKeyReportsNoCharge) {
  NewCache(/*capacity*/ 1000, /*strict*/ true, kFullChargeCacheMetadata);
  // A pinned 16-byte-key entry fills what the table's own charge leaves.
  S3FifoHandle* pinned = nullptr;
  ASSERT_OK(Insert("aaaaaaaaaaaaaaaa", /*charge*/ 1000 - cache_->GetUsage(),
                   &pinned));
  ASSERT_NE(nullptr, pinned);
  const size_t usage = cache_->GetUsage();
  ASSERT_EQ(1000, usage);
  // A 1-byte key is stored as a heap copy, charged as metadata.
  S3FifoHandle* h = cache_->CreateStandalone(
      "s", kNullUniqueId64x2, nullptr, &kNoopCacheItemHelper, /*charge*/ 3,
      /*allow_uncharged*/ true);
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(0, h->GetCharge(kFullChargeCacheMetadata));
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(pinned, true, false));
}

// Strict + no room + !allow_uncharged fails.
TEST_F(S3FifoCacheTest, CreateStandaloneUnchargedNotAllowed) {
  NewCache(/*capacity*/ 5, /*strict*/ true);
  S3FifoHandle* pinned = nullptr;
  EXPECT_OK(Insert("a", /*charge*/ 5, &pinned));
  ASSERT_NE(nullptr, pinned);
  S3FifoHandle* h = cache_->CreateStandalone(
      "s", kNullUniqueId64x2, nullptr, &kNoopCacheItemHelper, /*charge*/ 3,
      /*allow_uncharged*/ false);
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(5, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(pinned, true, false));
}

// Metadata charging adds overhead but preserves logical charge.
TEST_F(S3FifoCacheTest, FullMetadataCharge) {
  NewCache(/*capacity*/ 100000, /*strict*/ false, kFullChargeCacheMetadata);
  EXPECT_OK(Insert("a", /*charge*/ 1));
  S3FifoHandle* h = Lookup("a");
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(1, h->GetCharge(kFullChargeCacheMetadata));
  EXPECT_GT(cache_->GetUsage(), 1);
  // Pinned usage includes the pinned entry's share of the table
  // (TableChargeFor(1)), which the metadata charge also covers.
  EXPECT_EQ(
      cache_->GetUsage(),
      cache_->GetPinnedUsage() - S3FifoCacheShard::TableChargeFor(1) +
          S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount()));
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_GT(cache_->GetUsage(), 1);
}

// Under strict_capacity_limit the table only grows when the growth fits, so
// an admitted insert never leaves usage above capacity.
TEST_F(S3FifoCacheTest, StrictInsertDefersTableGrowth) {
  NewCache(/*capacity*/ 1 << 20, /*strict*/ true, kFullChargeCacheMetadata);
  std::vector<S3FifoHandle*> handles;
  auto key = [](int i) {
    char buf[8];
    snprintf(buf, sizeof(buf), "k%02d", i);
    return std::string(buf);
  };
  size_t entry_charge = 0;
  // 2 pinned entries: the 3rd takes the 4-home table past its 3/5 load
  // factor and would grow it by one home.
  for (int i = 0; i < 2; ++i) {
    const size_t before = cache_->GetUsage();
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert(key(i), /*charge*/ 1, &h));
    entry_charge = cache_->GetUsage() - before;
    handles.push_back(h);
  }
  ASSERT_EQ(4, cache_->GetTableAddressCount());
  const size_t growth =
      S3FifoCacheShard::MetaChargeFor(5) - S3FifoCacheShard::MetaChargeFor(4);

  // Room for the 3rd entry but not for the growth: admitted without
  // growing, so usage lands exactly on capacity.
  const size_t capacity = cache_->GetUsage() + entry_charge;
  cache_->SetCapacity(capacity);
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert(key(2), /*charge*/ 1, &h));
  handles.push_back(h);
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_EQ(capacity, cache_->GetUsage());

  // Room for another entry plus the growth: that insert grows the table.
  cache_->SetCapacity(capacity + entry_charge + growth);
  ASSERT_OK(Insert(key(3), /*charge*/ 1, &h));
  handles.push_back(h);
  EXPECT_EQ(5, cache_->GetTableAddressCount());
  EXPECT_EQ(capacity + entry_charge + growth, cache_->GetUsage());
  for (int i = 0; i <= 3; ++i) {
    EXPECT_TRUE(LookupBool(key(i)));
  }

  for (S3FifoHandle* p : handles) {
    EXPECT_FALSE(cache_->Release(p, true, false));
  }
}

// Under strict_capacity_limit, a full table whose growth does not fit
// evicts an unpinned entry, and grows once the step fits, instead of turning
// away every insert: each capacity below keeps admitting new entries, with
// or without a handle, and stays within capacity.
TEST_F(S3FifoCacheTest, StrictInsertEvictsForTableGrowth) {
  for (size_t capacity = 280; capacity <= 1200; capacity += 4) {
    NewCache(capacity, /*strict*/ true, kFullChargeCacheMetadata);
    for (int i = 0; i < 64; ++i) {
      const std::string key = "k" + std::to_string(i);
      if (i % 2 == 0) {
        S3FifoHandle* h = nullptr;
        ASSERT_OK(Insert(key, /*charge*/ 1, &h)) << "capacity " << capacity;
        EXPECT_FALSE(cache_->Release(h, true, false));
      } else {
        ASSERT_OK(Insert(key, /*charge*/ 1));
        EXPECT_TRUE(ContainsForTest(key)) << "capacity " << capacity;
      }
      EXPECT_LE(cache_->GetUsage(), capacity);
    }
  }
}

// Strict, no handle, no room -> OK but not inserted.
TEST_F(S3FifoCacheTest, StrictInsertWithoutHandleDropped) {
  NewCache(/*capacity*/ 3, /*strict*/ true);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  S3FifoHandle* pa = Lookup("a");
  S3FifoHandle* pb = Lookup("b");
  S3FifoHandle* pc = Lookup("c");
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  ASSERT_NE(nullptr, pc);
  EXPECT_OK(Insert("d"));
  EXPECT_EQ(nullptr, Lookup("d"));
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetOccupancyCount());
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  EXPECT_FALSE(cache_->Release(pc, true, false));
}

// Strict, with handle, no room -> MemoryLimit.
TEST_F(S3FifoCacheTest, StrictInsertWithHandleFails) {
  NewCache(/*capacity*/ 3, /*strict*/ true);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  S3FifoHandle* pa = Lookup("a");
  S3FifoHandle* pb = Lookup("b");
  S3FifoHandle* pc = Lookup("c");
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  ASSERT_NE(nullptr, pc);
  S3FifoHandle* pd = nullptr;
  Status s = Insert("d", /*charge*/ 1, &pd);
  EXPECT_TRUE(s.IsMemoryLimit());
  EXPECT_EQ(nullptr, pd);
  EXPECT_EQ(nullptr, Lookup("d"));
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  EXPECT_FALSE(cache_->Release(pc, true, false));
}

// Charges near SIZE_MAX neither wrap a capacity check nor usage: such an
// entry is refused (or left uncharged where allowed), strict or not, and
// usage stays exact.
TEST_F(S3FifoCacheTest, HugeChargesDoNotWrapAccounting) {
  constexpr size_t kHuge = std::numeric_limits<size_t>::max() - 10;
  for (bool strict : {true, false}) {
    NewCache(/*capacity*/ 1000, strict, kFullChargeCacheMetadata);
    // A pinned entry, so eviction attempts cannot change usage.
    S3FifoHandle* pinned = nullptr;
    ASSERT_OK(Insert("p", /*charge*/ 20, &pinned));
    const size_t usage = cache_->GetUsage();

    S3FifoHandle* h = nullptr;
    EXPECT_TRUE(Insert("huge", kHuge, &h).IsMemoryLimit());
    EXPECT_EQ(nullptr, h);
    EXPECT_EQ(usage, cache_->GetUsage());
    // Without a handle it is dropped, like any entry that does not fit.
    EXPECT_OK(Insert("huge2", kHuge));
    EXPECT_FALSE(ContainsForTest("huge2"));
    EXPECT_EQ(usage, cache_->GetUsage());

    // A 1-byte key adds heap-key metadata to the charge: the sum saturates.
    S3FifoHandle* s = cache_->CreateStandalone("s", kNullUniqueId64x2, nullptr,
                                               &kNoopCacheItemHelper, kHuge,
                                               /*allow_uncharged*/ true);
    ASSERT_NE(nullptr, s);
    EXPECT_EQ(0, s->GetCharge(kFullChargeCacheMetadata));
    EXPECT_EQ(usage, cache_->GetUsage());
    EXPECT_TRUE(cache_->Release(s, true, false));
    EXPECT_EQ(nullptr, cache_->CreateStandalone("t", kNullUniqueId64x2, nullptr,
                                                &kNoopCacheItemHelper, kHuge,
                                                /*allow_uncharged*/ false));
    EXPECT_EQ(usage, cache_->GetUsage());
    EXPECT_FALSE(cache_->Release(pinned, true, false));
  }
}

// Without strict_capacity_limit, an insert with a handle at the growth
// boundary: usage plus the entry fits in size_t, but a growth step on top
// would wrap. The table does not grow (a non-strict insert grows on the load
// factor only when the step fits capacity, and a free slot remains, so the
// out-of-slots growth is not reached) and usage stays exact. Usage gets near
// SIZE_MAX through a pinned standalone entry, as a charge that large has no
// slot.
TEST_F(S3FifoCacheTest, HugeChargeAtGrowthBoundaryDoesNotWrap) {
  if (sizeof(size_t) < 8) {
    // With a 32-bit size_t a charge near SIZE_MAX fits a slot's 32 bits,
    // so it is not standalone and the test's setup does not hold.
    ROCKSDB_GTEST_BYPASS("a slotless charge needs a 64-bit size_t");
    return;
  }
  NewCache(/*capacity*/ 1000, /*strict*/ false, kFullChargeCacheMetadata);
  // Two pinned 16-byte-key entries: the third new key takes the 4-home table
  // past its load factor and would grow it by one home.
  S3FifoHandle* a = nullptr;
  S3FifoHandle* b = nullptr;
  ASSERT_OK(Insert("aaaaaaaaaaaaaaaa", /*charge*/ 1, &a));
  ASSERT_OK(Insert("bbbbbbbbbbbbbbbb", /*charge*/ 1, &b));
  ASSERT_EQ(4, cache_->GetTableAddressCount());
  const size_t usage = cache_->GetUsage();
  const size_t charge = std::numeric_limits<size_t>::max() - usage - 10;
  S3FifoHandle* big = nullptr;
  ASSERT_OK(Insert("bigbigbigbigbigb", charge, &big));
  ASSERT_NE(nullptr, big);
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_EQ(usage + charge, cache_->GetUsage());

  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("cccccccccccccccc", /*charge*/ 1, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_EQ(usage + charge + 1, cache_->GetUsage());
  // Released, it stays cached and charged until evicted or erased.
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_EQ(usage + charge + 1, cache_->GetUsage());
  Erase("cccccccccccccccc");
  EXPECT_EQ(usage + charge, cache_->GetUsage());
  EXPECT_TRUE(cache_->Release(big, true, false));
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(a, true, false));
  EXPECT_FALSE(cache_->Release(b, true, false));
}

// An entry that can never fit, larger than the capacity left beside the
// smallest table's own metadata charge, is refused under
// strict_capacity_limit or dropped without a handle, and nothing is evicted
// for it first: every earlier unpinned entry stays. The same holds for
// CreateStandalone under strict_capacity_limit.
TEST_F(S3FifoCacheTest, OversizedInsertKeepsUnpinnedEntries) {
  auto expect_kept = [this](size_t usage) {
    for (int i = 0; i < 3; i++) {
      EXPECT_TRUE(ContainsForTest("k" + std::to_string(i)));
    }
    EXPECT_FALSE(ContainsForTest("big"));
    EXPECT_EQ(usage, cache_->GetUsage());
  };
  for (bool strict : {false, true}) {
    for (bool with_handle : {false, true}) {
      if (!strict && with_handle) {
        // Admitted over capacity, by the Cache contract.
        continue;
      }
      SCOPED_TRACE(std::string(strict ? "strict" : "not strict") +
                   (with_handle ? ", with handle" : ", without handle"));
      NewCache(/*capacity*/ 10, strict);
      InsertN("k", 3);
      S3FifoHandle* h = nullptr;
      const Status s = Insert("big", /*charge*/ 11, with_handle ? &h : nullptr);
      if (with_handle) {
        EXPECT_TRUE(s.IsMemoryLimit());
        EXPECT_EQ(nullptr, h);
      } else {
        EXPECT_OK(s);
      }
      expect_kept(3);
    }
  }

  // CreateStandalone under strict_capacity_limit: refused, or left
  // uncharged, without evicting.
  for (bool allow_uncharged : {false, true}) {
    SCOPED_TRACE(allow_uncharged ? "allow_uncharged" : "charged only");
    NewCache(/*capacity*/ 10, /*strict*/ true);
    InsertN("k", 3);
    S3FifoHandle* h = cache_->CreateStandalone(
        "big", S3FifoCacheShard::ComputeHash("big", 0), nullptr,
        &kNoopCacheItemHelper, /*charge*/ 11, allow_uncharged);
    expect_kept(3);
    if (allow_uncharged) {
      ASSERT_NE(nullptr, h);
      EXPECT_EQ(0, h->GetCharge(kDontChargeCacheMetadata));
      cache_->Release(h, true, false);
    } else {
      EXPECT_EQ(nullptr, h);
    }
  }

  // Full metadata charge: the entry fits the capacity on its own, but not
  // beside the 4-home table and ghost every shard keeps, so it can never fit.
  NewCache(/*capacity*/ 1000, /*strict*/ true, kFullChargeCacheMetadata);
  InsertN("k", 3);
  const size_t usage = cache_->GetUsage();
  EXPECT_OK(Insert("big",
                   /*charge*/ 1000 - S3FifoCacheShard::MetaChargeFor(4) + 1));
  expect_kept(usage);
}

#ifndef NDEBUG
// Under kFullChargeCacheMetadata, an insert that no table size could make fit
// is refused (or dropped) without scanning the process's readers under the
// shard mutex, however many retired slots wait for reclamation. Only an insert
// that could fit after a table shrink scans.
TEST_F(S3FifoCacheTest, NeverFittingInsertScansNoReaders) {
  for (bool strict : {false, true}) {
    for (bool with_handle : {false, true}) {
      if (!strict && with_handle) {
        continue;  // Admitted over capacity, by the Cache contract.
      }
      SCOPED_TRACE(std::string(strict ? "strict" : "not strict") +
                   (with_handle ? ", with handle" : ", without handle"));
      constexpr size_t kCapacity = 64 << 10;
      NewCache(kCapacity, strict, kFullChargeCacheMetadata);
      InsertN("k", 3);
      // Retired slots waiting: an erased entry's slot is retired after the
      // shard mutex is released.
      Erase("k0");
      std::atomic<int> scans{0};
      SyncPoint::GetInstance()->SetCallBack(
          "S3FifoCacheShard::OldestAnnouncedEpoch",
          [&](void*) { scans.fetch_add(1); });
      SyncPoint::GetInstance()->EnableProcessing();
      S3FifoHandle* h = nullptr;
      const Status s =
          Insert("big", /*charge*/ kCapacity + 1, with_handle ? &h : nullptr);
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      if (with_handle) {
        EXPECT_TRUE(s.IsMemoryLimit());
        EXPECT_EQ(nullptr, h);
      } else {
        EXPECT_OK(s);
      }
      EXPECT_EQ(0, scans.load());
      EXPECT_TRUE(ContainsForTest("k1"));
      EXPECT_TRUE(ContainsForTest("k2"));
      // An insert that fits beside the initial table but not beside a grown
      // one does scan, with a retired slot waiting: only a shrink after its
      // eviction could make room. So the probe above still fires.
      InsertN("m", 100);
      Erase("m0");
      ASSERT_GT(S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount()),
                S3FifoCacheShard::MetaChargeFor(4));
      SyncPoint::GetInstance()->SetCallBack(
          "S3FifoCacheShard::OldestAnnouncedEpoch",
          [&](void*) { scans.fetch_add(1); });
      SyncPoint::GetInstance()->EnableProcessing();
      // A 16-byte key, so no heap copy adds to the charge.
      ASSERT_OK(Insert("0123456789abcdef",
                       kCapacity - S3FifoCacheShard::MetaChargeFor(4)));
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      EXPECT_GE(scans.load(), 1);
    }
  }
}
#endif  // !NDEBUG

#ifndef NDEBUG
// A full shard of few large entries keeps a small table, and each insert
// retires the slot of the entry it evicts. Retired slots wait about two
// reclamation intervals before they are free again, so the table grows room
// for them: inserts into such a shard do not scan the process's readers under
// the shard mutex (Reclaim), and the unlocked scans still run.
TEST_F(S3FifoCacheTest, SmallFullTableInsertsScanNoReadersUnderLock) {
  constexpr size_t kCapacity = size_t{4} << 20;
  for (size_t entry : {size_t{96} << 10, size_t{256} << 10, size_t{1} << 20}) {
    for (CacheMetadataChargePolicy policy :
         {kDontChargeCacheMetadata, kFullChargeCacheMetadata}) {
      SCOPED_TRACE("entry " + std::to_string(entry) + ", policy " +
                   std::to_string(policy));
      NewCache(kCapacity, /*strict*/ false, policy);
      for (int i = 0; i < 200; i++) {
        ASSERT_OK(Insert("w" + std::to_string(i), entry));
      }
      std::atomic<int> scans{0};
      std::atomic<int> unlocked_scans{0};
      SyncPoint::GetInstance()->SetCallBack(
          "S3FifoCacheShard::OldestAnnouncedEpoch",
          [&](void*) { scans.fetch_add(1); });
      SyncPoint::GetInstance()->SetCallBack(
          "S3FifoCacheShard::ScanReaders",
          [&](void*) { unlocked_scans.fetch_add(1); });
      SyncPoint::GetInstance()->EnableProcessing();
      for (int i = 0; i < 1000; i++) {
        ASSERT_OK(Insert("k" + std::to_string(i), entry));
      }
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
      EXPECT_GT(unlocked_scans.load(), 0);
      EXPECT_EQ(0, scans.load() - unlocked_scans.load());
      EXPECT_TRUE(ContainsForTest("k999"));
      EXPECT_LE(
          cache_->GetTableAddressCount(),
          cache_->GetOccupancyCount() + S3FifoCacheShard::kRetiredSlotRoom + 1);
    }
  }
}
#endif  // !NDEBUG

// Both strict branches on one pinned shard, with mixed charges.
TEST_F(S3FifoCacheTest, StrictMixedChargesBothBranches) {
  NewCache(/*capacity*/ 10, /*strict*/ true);
  S3FifoHandle* pa = nullptr;
  S3FifoHandle* pb = nullptr;
  EXPECT_OK(Insert("a", /*charge*/ 6, &pa));
  EXPECT_OK(Insert("b", /*charge*/ 4, &pb));
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  EXPECT_OK(Insert("c", /*charge*/ 5));
  EXPECT_EQ(nullptr, Lookup("c"));
  S3FifoHandle* pc = nullptr;
  Status s = Insert("c", /*charge*/ 5, &pc);
  EXPECT_TRUE(s.IsMemoryLimit());
  EXPECT_EQ(nullptr, pc);
  EXPECT_EQ(10, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
}

// Strict still evicts unpinned entries to make room.
TEST_F(S3FifoCacheTest, StrictEvictsUnpinned) {
  NewCache(/*capacity*/ 3, /*strict*/ true);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  S3FifoHandle* pd = nullptr;
  EXPECT_OK(Insert("d", /*charge*/ 1, &pd));
  ASSERT_NE(nullptr, pd);
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_FALSE(cache_->Release(pd, true, false));
}

// Erase of a pinned entry detaches it; charge drops on last release.
TEST_F(S3FifoCacheTest, ErasePinnedDetaches) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 3));
  S3FifoHandle* h = Lookup("a");
  ASSERT_NE(nullptr, h);
  Erase("a");
  EXPECT_EQ(nullptr, Lookup("a"));
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(0, cache_->GetUsage());
}

// Erasing a missing key is a no-op.
TEST_F(S3FifoCacheTest, EraseMissingIsNoop) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  Erase("missing");
  EXPECT_EQ(1, cache_->GetUsage());
  EXPECT_TRUE(LookupBool("a"));
}

// Release with erase_if_last_ref removes an under-capacity entry.
TEST_F(S3FifoCacheTest, ReleaseEraseIfLastRef) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  S3FifoHandle* h = Lookup("a");
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(cache_->Release(h, true, true /*erase*/));
  EXPECT_EQ(nullptr, Lookup("a"));
  EXPECT_EQ(1, cache_->GetUsage());
  EXPECT_TRUE(LookupBool("b"));
}

// Shrinking capacity evicts by the eviction policy; growing keeps everything.
TEST_F(S3FifoCacheTest, SetCapacity) {
  NewCache(/*capacity*/ 5);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_OK(Insert("c"));
  EXPECT_OK(Insert("d"));
  EXPECT_OK(Insert("e"));
  cache_->SetCapacity(2);
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_FALSE(LookupBool("b"));
  EXPECT_FALSE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_TRUE(LookupBool("e"));
  EXPECT_EQ(2, cache_->GetUsage());
  cache_->SetCapacity(10);
  EXPECT_EQ(2, cache_->GetUsage());
  EXPECT_TRUE(LookupBool("d"));
}

// Toggling the strict limit changes insert behavior.
TEST_F(S3FifoCacheTest, SetStrictCapacityLimit) {
  NewCache(/*capacity*/ 1, /*strict*/ false);
  S3FifoHandle* pa = nullptr;
  EXPECT_OK(Insert("a", /*charge*/ 1, &pa));
  ASSERT_NE(nullptr, pa);
  cache_->SetStrictCapacityLimit(true);
  S3FifoHandle* pb = nullptr;
  Status s = Insert("b", /*charge*/ 1, &pb);
  EXPECT_TRUE(s.IsMemoryLimit());
  cache_->SetStrictCapacityLimit(false);
  EXPECT_OK(Insert("b", /*charge*/ 1, &pb));
  ASSERT_NE(nullptr, pb);
  EXPECT_EQ(2, cache_->GetUsage());
  // Over capacity, but a Release does not erase.
  EXPECT_FALSE(cache_->Release(pa, true, false));
  EXPECT_FALSE(cache_->Release(pb, true, false));
  EXPECT_EQ(2, cache_->GetUsage());
}

// GetOccupancyCount counts the entries in the table (a standalone entry is
// not one), and GetTableAddressCount, the homes the load factor divides by,
// is positive.
TEST_F(S3FifoCacheTest, OccupancyAndTableAddresses) {
  NewCache(/*capacity*/ 10);
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  EXPECT_EQ(2, cache_->GetOccupancyCount());
  EXPECT_GT(cache_->GetTableAddressCount(), 0);
  S3FifoHandle* h = cache_->CreateStandalone(
      "s", kNullUniqueId64x2, nullptr, &kNoopCacheItemHelper, /*charge*/ 1,
      /*allow_uncharged*/ false);
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(2, cache_->GetOccupancyCount());
  EXPECT_TRUE(cache_->Release(h, true, false));
}

// A capacity cut below the grown slot table's own metadata charge evicts
// every entry; the empty table then shrinks, so the shard keeps caching
// within the new capacity instead of turning every key away.
TEST_F(S3FifoCacheTest, SetCapacityBelowTableChargeKeepsCaching) {
  for (bool strict : {false, true}) {
    NewCache(/*capacity*/ 1 << 20, strict, kFullChargeCacheMetadata);
    for (int i = 0; i < 400; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 4000));
    }
    cache_->SetCapacity(16 << 10);
    EXPECT_LE(cache_->GetUsage(), size_t{16} << 10);
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("z", /*charge*/ 1000, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(
        cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
    EXPECT_TRUE(ContainsForTest("z"));
    EXPECT_LE(cache_->GetUsage(), size_t{16} << 10);
  }
  // An entry pinned through the cut keeps the table in use; once it is
  // released, the next insert evicts it and shrinks the table.
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kFullChargeCacheMetadata);
  S3FifoHandle* pinned = nullptr;
  ASSERT_OK(Insert("p", /*charge*/ 4000, &pinned));
  for (int i = 0; i < 400; ++i) {
    ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 4000));
  }
  cache_->SetCapacity(16 << 10);
  EXPECT_FALSE(
      cache_->Release(pinned, /*useful*/ true, /*erase_if_last_ref*/ false));
  ASSERT_OK(Insert("z", /*charge*/ 1000));
  EXPECT_FALSE(ContainsForTest("p"));
  EXPECT_TRUE(ContainsForTest("z"));
  EXPECT_LE(cache_->GetUsage(), size_t{16} << 10);
}

// A cut that evicts every entry while the table's own charge still fits
// also shrinks the emptied table, so normal-size entries fit again.
TEST_F(S3FifoCacheTest, SetCapacityJustAboveTableChargeShrinksTable) {
  for (bool strict : {false, true}) {
    NewCache(/*capacity*/ 1 << 20, strict, kFullChargeCacheMetadata);
    for (int i = 0; i < 400; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 4000));
    }
    const size_t table_charge =
        S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount());
    // No entry fits beside the table's charge, so all are evicted, but the
    // table's charge alone is within the new capacity.
    cache_->SetCapacity(table_charge + 2000);
    EXPECT_EQ(0, cache_->GetOccupancyCount());
    EXPECT_LT(S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount()),
              table_charge);
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("z", /*charge*/ 4000, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(
        cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
    EXPECT_TRUE(ContainsForTest("z"));
  }
}

// Entries erased while pinned keep their slots but leave the load factor's
// count. The table grows past them instead of refusing new keys while
// capacity is free.
TEST_F(S3FifoCacheTest, ErasedPinnedSlotsDoNotBlockGrowth) {
  for (bool strict : {false, true}) {
    NewCache(/*capacity*/ 1 << 20, strict);
    std::vector<S3FifoHandle*> pinned;
    for (int i = 0; i < 100; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
      pinned.push_back(h);
    }
    for (int i = 0; i < 100; ++i) {
      const std::string key = "p" + std::to_string(i);
      cache_->Erase(key, S3FifoCacheShard::ComputeHash(key, 0));
    }
    for (int i = 0; i < 200; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(
          Insert("n" + std::to_string(i), /*charge*/ 1, strict ? &h : nullptr));
      if (h != nullptr) {
        cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false);
      }
    }
    for (int i = 0; i < 200; ++i) {
      EXPECT_TRUE(ContainsForTest("n" + std::to_string(i))) << i;
    }
    for (S3FifoHandle* h : pinned) {
      EXPECT_TRUE(
          cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
    }
    EXPECT_EQ(0, cache_->GetPinnedUsage());
  }
}

// Under kFullChargeCacheMetadata each pinned entry's share of the slot table
// (TableChargeFor(1)) counts toward pinned usage, as HyperClockCache counts
// each pinned handle; a 16-byte key, the block cache's, has no heap key copy
// to stand in for it. Without a metadata charge only the charges count.
TEST_F(S3FifoCacheTest, PinnedUsageCountsSlotShare) {
  for (CacheMetadataChargePolicy policy :
       {kDontChargeCacheMetadata, kFullChargeCacheMetadata}) {
    SCOPED_TRACE(policy == kFullChargeCacheMetadata ? "full charge"
                                                    : "no metadata charge");
    NewCache(/*capacity*/ 1 << 20, /*strict*/ false, policy);
    std::vector<S3FifoHandle*> pinned;
    for (int i = 0; i < 10; ++i) {
      std::string key = "p" + std::to_string(i);
      key.resize(16, '_');
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert(key, /*charge*/ 100, &h));
      pinned.push_back(h);
    }
    const size_t per_entry = policy == kFullChargeCacheMetadata
                                 ? 100 + S3FifoCacheShard::TableChargeFor(1)
                                 : 100;
    EXPECT_EQ(10 * per_entry, cache_->GetPinnedUsage());
    for (S3FifoHandle* h : pinned) {
      cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false);
    }
    EXPECT_EQ(0, cache_->GetPinnedUsage());
  }
}

// Without strict_capacity_limit, load-factor growth (InsertItem step 4) takes a
// step only when its metadata charge fits beside the entry (a step that does
// not fit evicts one entry and waits for room), so usage stays within
// capacity here. (A table out of free slots, step 6, may take a small step
// past capacity: see NonStrictKeepsCachingPinnedInsertsPastCapacity.)
TEST_F(S3FifoCacheTest, NonStrictGrowthStaysWithinCapacity) {
  const size_t kCapacity = 64 << 10;
  NewCache(kCapacity, /*strict*/ false, kFullChargeCacheMetadata);
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(Insert("big" + std::to_string(i), /*charge*/ 1000));
  }
  for (int i = 0; i < 400; ++i) {
    ASSERT_OK(Insert("small" + std::to_string(i), /*charge*/ 100));
    EXPECT_LE(cache_->GetUsage(), kCapacity) << i;
  }
  // The newest entry survives a hit and release.
  S3FifoHandle* h = Lookup("small399");
  ASSERT_NE(nullptr, h);
  EXPECT_FALSE(
      cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
  EXPECT_TRUE(ContainsForTest("small399"));
}

// Steady churn (a full shard where every insert evicts) reuses retired slots
// without piling up stale free-slot indices, so reclamation never pays for an
// O(table) rebuild of the free list under the mutex.
TEST_F(S3FifoCacheTest, SteadyChurnDoesNotRebuildFreeSlots) {
  for (bool hashed_key : {false, true}) {
    SCOPED_TRACE(hashed_key ? "16-byte keys" : "heap keys");
    NewCache(/*capacity*/ 1000);
    for (int i = 0; i < 200000; ++i) {
      std::string key = "k" + std::to_string(i);
      if (hashed_key) {
        key.resize(16, '_');
      }
      ASSERT_OK(Insert(key));
    }
    EXPECT_EQ(1000, cache_->GetOccupancyCount());
    EXPECT_EQ(0, cache_->TEST_GetFreeSlotRebuilds());
    EXPECT_TRUE(cache_->TEST_FreeListMatchesTable());
  }
}

// A last Release never erases an entry because the shard is over capacity
// (as in HyperClockCache): pinned entries pushed usage over capacity, and a
// hot entry admitted then, looked up and released again, stays cached. The
// next insert evicts by the eviction policy instead.
TEST_F(S3FifoCacheTest, OverCapacityReleaseKeepsHotEntry) {
  NewCache(/*capacity*/ 10);
  std::vector<S3FifoHandle*> pins;
  for (int i = 0; i < 10; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pins.push_back(h);
  }
  S3FifoHandle* hot = nullptr;
  ASSERT_OK(Insert("hot", /*charge*/ 1, &hot));
  ASSERT_NE(nullptr, hot);
  EXPECT_EQ(11, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(hot, true, false));
  EXPECT_TRUE(ContainsForTest("hot"));
  for (int i = 0; i < 3; ++i) {
    S3FifoHandle* h = Lookup("hot");
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  EXPECT_TRUE(ContainsForTest("hot"));
  EXPECT_EQ(11, cache_->GetUsage());
  // Releasing a pin does not erase it either.
  EXPECT_FALSE(cache_->Release(pins[0], true, false));
  EXPECT_TRUE(ContainsForTest("p0"));
  for (size_t i = 1; i < pins.size(); ++i) {
    EXPECT_FALSE(cache_->Release(pins[i], true, false));
  }
  // The next insert evicts the oldest unpinned entries, p0 and p1.
  ASSERT_OK(Insert("new"));
  EXPECT_EQ(10, cache_->GetUsage());
  EXPECT_FALSE(ContainsForTest("p0"));
  EXPECT_FALSE(ContainsForTest("p1"));
  EXPECT_TRUE(ContainsForTest("hot"));
}

#if !defined(MUST_FREE_HEAP_ALLOCATIONS) && !defined(__SANITIZE_THREAD__)
// A key copy that cannot be allocated fails the insert with MemoryLimit,
// leaving the value with the caller and nothing cached or charged. (Sanitizer
// allocators abort on such a request instead of returning nullptr.) See also
// HeapKeyAllocFailureReturnsMemoryLimit, which fails it through a sync point.
TEST_F(S3FifoCacheTest, KeyAllocationFailureFailsInsert) {
  NewCache(/*capacity*/ 100);
  const char byte = 'k';
  // malloc refuses this size, so the key bytes are never read.
  const Slice huge(&byte, std::numeric_limits<size_t>::max() / 2);
  const UniqueId64x2 hash{{1, 2}};
  S3FifoHandle* handle = nullptr;
  Status s =
      cache_->Insert(huge, hash, /*value*/ nullptr, &kNoopCacheItemHelper,
                     /*charge*/ 1, &handle, Cache::Priority::LOW);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, handle);
  EXPECT_EQ(0, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_EQ(nullptr, cache_->CreateStandalone(huge, hash, /*value*/ nullptr,
                                              &kNoopCacheItemHelper,
                                              /*charge*/ 1,
                                              /*allow_uncharged*/ true));
}
#endif  // !MUST_FREE_HEAP_ALLOCATIONS && !__SANITIZE_THREAD__

// Batched iteration visits every entry exactly once.
TEST_F(S3FifoCacheTest, ApplyToSomeEntriesCoversAll) {
  NewCache(/*capacity*/ 100);
  for (int i = 0; i < 10; i++) {
    EXPECT_OK(Insert("key" + std::to_string(i)));
  }
  std::set<std::string> seen;
  size_t total = 0;
  size_t state = 0;
  while (state != SIZE_MAX) {
    cache_->ApplyToSomeEntries(
        [&](const Slice& key, Cache::ObjectPtr /*value*/, size_t charge,
            const Cache::CacheItemHelper* /*helper*/) {
          EXPECT_EQ(1, charge);
          seen.insert(key.ToString());
          total++;
        },
        /*average_entries_per_lock*/ 3, &state);
  }
  EXPECT_EQ(10, total);
  EXPECT_EQ(10, seen.size());
}

// A batch size near SIZE_MAX visits every entry in one call and finishes:
// the batch end must not wrap below the first slot.
TEST_F(S3FifoCacheTest, ApplyToSomeEntriesHugeBatchFinishes) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  for (size_t batch : {SIZE_MAX, SIZE_MAX - 1}) {
    size_t visited = 0;
    size_t state = 0;
    cache_->ApplyToSomeEntries(
        [&](const Slice&, Cache::ObjectPtr, size_t,
            const Cache::CacheItemHelper*) { ++visited; },
        batch, &state);
    EXPECT_EQ(2, visited);
    EXPECT_EQ(SIZE_MAX, state);
  }

  // Through the sharded dispatcher, which calls again until every shard
  // reports SIZE_MAX.
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 1 << 20, /*num_shard_bits*/ 1,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, /*charge*/ 1));
  }
  Cache::ApplyToAllEntriesOptions all;
  all.average_entries_per_lock = SIZE_MAX;
  size_t entries = 0;
  cache->ApplyToAllEntries([&](const Slice&, Cache::ObjectPtr, size_t,
                               const Cache::CacheItemHelper*) { ++entries; },
                           all);
  EXPECT_EQ(10, entries);
}

// EraseUnRefEntries drops only unpinned entries.
TEST_F(S3FifoCacheTest, EraseUnRefEntriesKeepsPinned) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a", /*charge*/ 2));
  EXPECT_OK(Insert("b", /*charge*/ 3));
  EXPECT_OK(Insert("c", /*charge*/ 4));
  S3FifoHandle* h = Lookup("b");
  ASSERT_NE(nullptr, h);
  cache_->EraseUnRefEntries();
  EXPECT_EQ(nullptr, Lookup("a"));
  EXPECT_EQ(nullptr, Lookup("c"));
  EXPECT_EQ(3, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetPinnedUsage());
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_EQ(3, cache_->GetUsage());
}

// Secondary-cache lookup parameters are ignored without secondary.
TEST_F(S3FifoCacheTest, LookupIgnoresSecondaryParameters) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  Cache::CreateContext context;
  Cache::CacheItemHelper secondary_helper(CacheEntryRole::kMisc, nullptr,
                                          DummySize, DummySaveTo, DummyCreate,
                                          &kNoopCacheItemHelper);
  S3FifoHandle* h = cache_->Lookup("a", S3FifoCacheShard::ComputeHash("a", 0),
                                   &secondary_helper, &context,
                                   Cache::Priority::HIGH, nullptr);
  ASSERT_NE(nullptr, h);
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_EQ(nullptr,
            cache_->Lookup("missing", kNullUniqueId64x2, &secondary_helper,
                           &context, Cache::Priority::HIGH, nullptr));
}

// Priorities do not affect probation order.
TEST_F(S3FifoCacheTest, PriorityIgnored) {
  NewCache(/*capacity*/ 2);
  EXPECT_OK(Insert("a", /*charge*/ 1, nullptr, Cache::Priority::HIGH));
  EXPECT_OK(Insert("b", /*charge*/ 1, nullptr, Cache::Priority::BOTTOM));
  ValidateProbationList({"a", "b"});
  EXPECT_OK(Insert("c", /*charge*/ 1, nullptr, Cache::Priority::HIGH));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
}

// There is no positional constructor, so positional calls written for this or
// another cache's options, in the order of ShardedCacheOptions (fifth: metadata
// charge policy) or HyperClockCacheOptions (second: estimated entry charge), do
// not compile.
static_assert(
    !std::is_constructible_v<S3FifoCacheOptions, size_t, int, bool,
                             std::nullptr_t, bool, CacheMetadataChargePolicy>);
static_assert(
    !std::is_constructible_v<S3FifoCacheOptions, size_t, int, bool,
                             std::nullptr_t, CacheMetadataChargePolicy>);
static_assert(
    !std::is_constructible_v<S3FifoCacheOptions, size_t, size_t, int, bool,
                             std::nullptr_t, CacheMetadataChargePolicy>);

// Factory builds a working cache behind the Cache interface.
TEST_F(S3FifoCacheTest, MakeSharedCacheBasic) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 10, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_STREQ("S3FifoCache", cache->Name());
  EXPECT_EQ(10, cache->GetCapacity());
  EXPECT_FALSE(cache->HasStrictCapacityLimit());
  EXPECT_OK(cache->Insert("k1", reinterpret_cast<Cache::ObjectPtr>(42),
                          &kNoopCacheItemHelper, /*charge*/ 1));
  Cache::Handle* h = cache->Lookup("k1");
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(42, reinterpret_cast<uintptr_t>(cache->Value(h)));
  EXPECT_EQ(1, cache->GetCharge(h));
  EXPECT_EQ(&kNoopCacheItemHelper, cache->GetCacheItemHelper(h));
  EXPECT_EQ(1, cache->GetUsage());
  EXPECT_EQ(1, cache->GetPinnedUsage());
  cache->Release(h);
  EXPECT_EQ(0, cache->GetPinnedUsage());
  cache->Erase("k1");
  EXPECT_EQ(nullptr, cache->Lookup("k1"));
  EXPECT_EQ(0, cache->GetUsage());
}

// Probation order holds through the sharded Cache interface (1 shard).
TEST_F(S3FifoCacheTest, CacheInterfaceFifoOrder) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 3, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_OK(cache->Insert("b", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_OK(cache->Insert("c", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_OK(cache->Insert("d", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_EQ(nullptr, cache->Lookup("a"));
  for (const char* k : {"b", "c", "d"}) {
    Cache::Handle* h = cache->Lookup(k);
    EXPECT_NE(nullptr, h) << k;
    if (h) {
      cache->Release(h);
    }
  }
  EXPECT_EQ(3, cache->GetOccupancyCount());
  EXPECT_GT(cache->GetTableAddressCount(), 0);
}

// Strict asymmetry through the Cache interface.
TEST_F(S3FifoCacheTest, CacheInterfaceStrict) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 2, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ true,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_OK(cache->Insert("b", nullptr, &kNoopCacheItemHelper, 1));
  Cache::Handle* pa = cache->Lookup("a");
  Cache::Handle* pb = cache->Lookup("b");
  ASSERT_NE(nullptr, pa);
  ASSERT_NE(nullptr, pb);
  EXPECT_OK(cache->Insert("c", nullptr, &kNoopCacheItemHelper, 1));
  EXPECT_EQ(nullptr, cache->Lookup("c"));
  Cache::Handle* pc = nullptr;
  Status s = cache->Insert("c", nullptr, &kNoopCacheItemHelper, 1, &pc);
  EXPECT_TRUE(s.IsMemoryLimit());
  EXPECT_EQ(nullptr, pc);
  cache->Release(pa);
  cache->Release(pb);
}

// Option validation and defaults.
TEST_F(S3FifoCacheTest, MakeSharedCacheValidation) {
  S3FifoCacheOptions bad = TestS3FifoOptions(
      /*capacity*/ 10, /*num_shard_bits*/ 20, /*strict_capacity_limit*/ false,
      kDefaultCacheMetadataChargePolicy);
  EXPECT_EQ(nullptr, bad.MakeSharedCache());
  // Large enough for the slot table, charged under the default
  // kFullChargeCacheMetadata.
  S3FifoCacheOptions dflt = TestS3FifoOptions(
      /*capacity*/ 1000, /*num_shard_bits*/ -1, /*strict_capacity_limit*/ false,
      kDefaultCacheMetadataChargePolicy);
  std::shared_ptr<Cache> cache = dflt.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
  Cache::Handle* h = cache->Lookup("a");
  EXPECT_NE(nullptr, h);
  if (h) {
    cache->Release(h);
  }
}

#ifndef NDEBUG
// A shard whose slot-table reservation fails makes MakeSharedCache return
// nullptr (instead of aborting the process); the shards already built are
// destroyed cleanly.
TEST_F(S3FifoCacheTest, ReservationFailureReturnsNull) {
  int shards_seen = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::S3FifoCacheShard:Reserved", [&](void* arg) {
        // Fail the third shard's reservation.
        if (++shards_seen == 3) {
          *static_cast<S3FifoHandle**>(arg) = nullptr;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 1 << 20, /*num_shard_bits*/ 2,
      /*strict_capacity_limit*/ false, kDefaultCacheMetadataChargePolicy);
  EXPECT_EQ(nullptr, opts.MakeSharedCache());
  EXPECT_EQ(4, shards_seen);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // Without the injected failure the same options work.
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
}
#endif  // NDEBUG

#ifndef NDEBUG
// A key that is not 16 bytes is copied to the heap. When that copy cannot be
// allocated, Insert returns MemoryLimit, clears *handle and leaves the cache
// unchanged; CreateStandalone returns nullptr. 16-byte keys need no copy and
// are unaffected. See also KeyAllocationFailureFailsInsert, which fails a
// real allocation.
TEST_F(S3FifoCacheTest, HeapKeyAllocFailureReturnsMemoryLimit) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("a"));
  const size_t usage = cache_->GetUsage();
  int failed_allocs = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::NewHeapKey:Malloc", [&](void* arg) {
        auto** hk = static_cast<S3FifoHandle::HeapKey**>(arg);
        free(*hk);
        *hk = nullptr;
        ++failed_allocs;
      });
  SyncPoint::GetInstance()->EnableProcessing();
  S3FifoHandle sentinel;
  S3FifoHandle* h = &sentinel;
  EXPECT_TRUE(Insert("b", /*charge*/ 1, &h).IsMemoryLimit());
  EXPECT_EQ(nullptr, h);
  EXPECT_TRUE(Insert("c").IsMemoryLimit());
  EXPECT_EQ(nullptr,
            cache_->CreateStandalone("s", kNullUniqueId64x2, nullptr,
                                     &kNoopCacheItemHelper, /*charge*/ 1,
                                     /*allow_uncharged*/ true));
  EXPECT_EQ(3, failed_allocs);
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(ContainsForTest("b"));
  EXPECT_FALSE(ContainsForTest("c"));
  const std::string inline_key(S3FifoCacheShard::kInlineKeySize, 'k');
  EXPECT_OK(Insert(inline_key));
  EXPECT_EQ(3, failed_allocs);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_OK(Insert("b"));
  EXPECT_TRUE(ContainsForTest("b"));
}
#endif  // NDEBUG

// ApplyToAllEntries and EraseUnRefEntries through the interface.
TEST_F(S3FifoCacheTest, CacheInterfaceBulkOps) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 100, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 5; i++) {
    EXPECT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, 1));
  }
  size_t total = 0;
  cache->ApplyToAllEntries(
      [&](const Slice& /*key*/, Cache::ObjectPtr /*value*/, size_t charge,
          const Cache::CacheItemHelper* /*helper*/) {
        EXPECT_EQ(1, charge);
        total++;
      },
      {});
  EXPECT_EQ(5, total);
  Cache::Handle* pinned = cache->Lookup("k0");
  ASSERT_NE(nullptr, pinned);
  cache->EraseUnRefEntries();
  EXPECT_EQ(1, cache->GetUsage());
  EXPECT_EQ(nullptr, cache->Lookup("k1"));
  cache->Release(pinned);
  Cache::Handle* h = cache->Lookup("k0");
  EXPECT_NE(nullptr, h);
  if (h) {
    cache->Release(h);
  }
  EXPECT_EQ(0, cache->GetPinnedUsage());
  EXPECT_EQ(1, cache->GetUsage());
}

// Under kFullChargeCacheMetadata an empty shard is already charged for its
// table, and entries add both their charge and the homes the table grows by.
TEST_F(S3FifoCacheTest, MetadataChargeIncludesTableAddresses) {
  NewCache(/*capacity*/ 1 << 20, /*strict_capacity_limit*/ false,
           kFullChargeCacheMetadata);
  const size_t empty_usage = cache_->GetUsage();
  EXPECT_GT(empty_usage, 0);
  EXPECT_EQ(0, cache_->GetOccupancyCount());

  for (int i = 0; i < 32; ++i) {
    EXPECT_OK(Insert("k" + std::to_string(i)));
  }

  EXPECT_EQ(32, cache_->GetOccupancyCount());
  EXPECT_EQ(32, cache_->GetOccupancyCount());
  EXPECT_GT(cache_->GetUsage(), empty_usage + 32);
  EXPECT_GT(cache_->GetTableAddressCount(), 16);
}

// A batched walk visits every entry exactly once even when inserts between
// batches grow the table: slots never move, so the next slot index stays a
// valid resume point.
TEST_F(S3FifoCacheTest, ApplyToAllEntriesCoversEachKeyOnceAcrossResize) {
  NewCache(/*capacity*/ 1 << 20);
  auto insert_hashed = [&](const std::string& key) {
    EXPECT_OK(cache_->Insert(key, S3FifoCacheShard::ComputeHash(key, 0),
                             nullptr, &kNoopCacheItemHelper, 1, nullptr,
                             Cache::Priority::LOW));
  };
  for (int i = 0; i < 15; ++i) {
    insert_hashed("k" + std::to_string(i));
  }
  const size_t length_before = cache_->GetTableAddressCount();

  std::multiset<std::string> visited;
  auto record = [&](const Slice& key, Cache::ObjectPtr /*value*/,
                    size_t /*charge*/,
                    const Cache::CacheItemHelper* /*helper*/) {
    visited.insert(key.ToString());
  };
  size_t state = 0;
  cache_->ApplyToSomeEntries(record, length_before / 2, &state);
  ASSERT_NE(SIZE_MAX, state);
  EXPECT_GT(visited.size(), 0);
  EXPECT_LT(visited.size(), 15);

  // ShardedCache::ApplyToAllEntries releases the shard mutex between calls,
  // so an insert may grow the table here.
  for (int i = 15; i < 64; ++i) {
    insert_hashed("k" + std::to_string(i));
  }
  ASSERT_GT(cache_->GetTableAddressCount(), length_before);
  while (state != SIZE_MAX) {
    cache_->ApplyToSomeEntries(record, /*average_entries_per_lock*/ 4, &state);
  }

  for (int i = 0; i < 15; ++i) {
    EXPECT_EQ(1, visited.count("k" + std::to_string(i)));
  }
  for (const std::string& key : visited) {
    EXPECT_EQ(1, visited.count(key)) << key;
  }
}

// Threads mixing inserts (with and without a handle), lookups, erases,
// SetCapacity, walks and releases (some erasing) leave usage equal to the
// charge of the entries left and nothing pinned.
TEST_F(S3FifoCacheTest, ConcurrentOpsKeepUsageConsistent) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 1000, /*num_shard_bits*/ 2, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);

  constexpr int kThreads = 4;
  constexpr int kOpsPerThread = 20000;
  std::vector<port::Thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&cache, t]() {
      Random rnd(301 + t);
      std::vector<Cache::Handle*> held;
      for (int i = 0; i < kOpsPerThread; ++i) {
        const std::string key = "k" + std::to_string(rnd.Uniform(400));
        switch (rnd.Uniform(6)) {
          case 0: {
            Cache::Handle* h = nullptr;
            EXPECT_OK(cache->Insert(key, nullptr, &kNoopCacheItemHelper,
                                    1 + rnd.Uniform(10),
                                    rnd.OneIn(2) ? &h : nullptr));
            if (h != nullptr) {
              held.push_back(h);
            }
            break;
          }
          case 1:
          case 2: {
            Cache::Handle* h = cache->Lookup(key);
            if (h != nullptr) {
              held.push_back(h);
            }
            break;
          }
          case 3:
            cache->Erase(key);
            break;
          case 4:
            if (rnd.OneIn(50)) {
              cache->SetCapacity(rnd.OneIn(2) ? 500 : 1000);
            }
            break;
          default:
            if (rnd.OneIn(50)) {
              cache->ApplyToAllEntries(
                  [](const Slice& /*key*/, Cache::ObjectPtr /*value*/,
                     size_t /*charge*/,
                     const Cache::CacheItemHelper* /*helper*/) {},
                  {});
            }
            break;
        }
        if (held.size() > 8 || (!held.empty() && rnd.OneIn(3))) {
          const size_t idx = rnd.Uniform(static_cast<int>(held.size()));
          cache->Release(held[idx], /*erase_if_last_ref*/ rnd.OneIn(10));
          held[idx] = held.back();
          held.pop_back();
        }
      }
      for (Cache::Handle* h : held) {
        cache->Release(h);
      }
    });
  }
  for (port::Thread& thread : threads) {
    thread.join();
  }

  size_t charge_sum = 0;
  cache->ApplyToAllEntries(
      [&](const Slice& /*key*/, Cache::ObjectPtr /*value*/, size_t charge,
          const Cache::CacheItemHelper* /*helper*/) { charge_sum += charge; },
      {});
  EXPECT_EQ(0, cache->GetPinnedUsage());
  EXPECT_EQ(charge_sum, cache->GetUsage());
}

// Under kDontChargeCacheMetadata usage is the entries' charge alone, also
// after the table grows.
TEST_F(S3FifoCacheTest, UsageStaysPayloadOnlyAcrossResizeWithNoMetadataCharge) {
  NewCache(/*capacity*/ 1 << 20, /*strict_capacity_limit*/ false,
           kDontChargeCacheMetadata);
  for (int i = 0; i < 100; ++i) {
    EXPECT_OK(Insert("k" + std::to_string(i), /*charge*/ 2));
  }
  EXPECT_EQ(200, cache_->GetUsage());
  for (int i = 100; i < 500; ++i) {
    EXPECT_OK(Insert("k" + std::to_string(i), /*charge*/ 1));
  }
  EXPECT_EQ(600, cache_->GetUsage());
}

// Rules out promoting at >= 1 (b would survive), at >= 3 or never (a would
// be evicted), and plain FIFO (a, the oldest, would be evicted).
TEST_F(S3FifoCacheTest, TwoHitsPromoteOneHitEvicts) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  HitNTimes("a", 2);
  EXPECT_OK(Insert("b"));
  HitNTimes("b", 1);
  for (int i = 0; i < 8; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  EXPECT_OK(Insert("x"));
  EXPECT_TRUE(LookupBool("a"));
  EXPECT_FALSE(LookupBool("b"));
  EXPECT_EQ(10, cache_->GetUsage());
}

// Rules out plain FIFO and never-promote: the oldest entry survives pressure
// that evicts newer cold entries because its hits promoted it.
TEST_F(S3FifoCacheTest, PromotedEntrySurvivesColdPressure) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("old"));
  HitNTimes("old", 2);
  for (int i = 0; i < 9; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  EXPECT_OK(Insert("new"));
  EXPECT_TRUE(LookupBool("old"));
  EXPECT_FALSE(LookupBool("c0"));
  EXPECT_EQ(10, cache_->GetUsage());
}

// A resident entry with counter n is evicted after exactly 9n other resident
// evictions. Rules out moving to the head instead of the tail (k would go
// after 0), a single reference bit (k with 2 hits would go after 9), and not
// decrementing (k would never go).
TEST_F(S3FifoCacheTest, ResidentSecondChanceExactLaps) {
  EXPECT_EQ(0, CountEvictionsBeforeK(0));
  EXPECT_EQ(9, CountEvictionsBeforeK(1));
  EXPECT_EQ(18, CountEvictionsBeforeK(2));
}

// The resident clock evicts in FIFO-reinsertion order: an entry promoted
// while the hand is mid-ring becomes the newest, and erasing the entry under
// the hand moves the hand to the next oldest. Reinsertion order, traced:
// [a1 b0 c0] +u -> a rotates, b evicted -> [c0 u0 a0]; +w -> c evicted
// -> [u0 a0 w0]; erase u -> [a0 w1]; +p -> a evicted. A hand left on the
// erased entry, or moved to its predecessor, would evict w or p instead.
TEST_F(S3FifoCacheTest, ResidentClockKeepsReinsertionOrder) {
  std::vector<std::string> evicted;
  eviction_callback_ = [&evicted](const Slice& key, Cache::Handle* /*h*/,
                                  bool /*was_hit*/) {
    evicted.push_back(key.ToString());
    return false;
  };
  NewCache(/*capacity*/ 4);
  for (const char* k : {"a", "b", "c"}) {
    EXPECT_OK(Insert(k));
    HitNTimes(k, 2);
  }
  EXPECT_OK(Insert("s"));
  // Promotes a, b, c in that order and evicts s.
  EXPECT_OK(Insert("t"));
  Erase("t");
  HitNTimes("a", 1);
  EXPECT_OK(Insert("u"));
  HitNTimes("u", 2);
  EXPECT_OK(Insert("v"));
  Erase("v");
  EXPECT_OK(Insert("w"));
  HitNTimes("w", 2);
  EXPECT_OK(Insert("x"));
  Erase("x");
  Erase("u");
  HitNTimes("w", 1);
  EXPECT_OK(Insert("p"));
  HitNTimes("p", 2);
  EXPECT_OK(Insert("q", /*charge*/ 2));
  EXPECT_EQ((std::vector<std::string>{"s", "b", "c", "a"}), evicted);
  EXPECT_TRUE(ContainsForTest("w"));
  EXPECT_TRUE(ContainsForTest("p"));
  EXPECT_TRUE(ContainsForTest("q"));
  EXPECT_EQ(4, cache_->GetUsage());
  eviction_callback_ = nullptr;
}

// Rules out an unbounded counter (100 hits would survive 100 laps worth of
// evictions) and saturation at any value other than 3.
TEST_F(S3FifoCacheTest, FrequencySaturatesAtThree) {
  EXPECT_EQ(27, CountEvictionsBeforeK(3));
  EXPECT_EQ(27, CountEvictionsBeforeK(100));
}

// Rules out counting a promoted entry's charge again on entering resident,
// and dropping it.
TEST_F(S3FifoCacheTest, PromotionPreservesUsage) {
  NewCache(/*capacity*/ 30);
  EXPECT_OK(Insert("k", /*charge*/ 10));
  HitNTimes("k", 2);
  EXPECT_OK(Insert("a", /*charge*/ 9));
  EXPECT_OK(Insert("b", /*charge*/ 9));
  EXPECT_OK(Insert("c", /*charge*/ 2));
  EXPECT_EQ(30, cache_->GetUsage());
  // Promotes k and evicts a: 30 - 9 + 5.
  EXPECT_OK(Insert("d", /*charge*/ 5));
  EXPECT_TRUE(LookupBool("k"));
  EXPECT_FALSE(LookupBool("a"));
  EXPECT_TRUE(LookupBool("b"));
  EXPECT_TRUE(LookupBool("c"));
  EXPECT_TRUE(LookupBool("d"));
  EXPECT_EQ(26, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// Priority is ignored: HIGH and LOW entries with the same access pattern
// behave identically. Rules out seeding the counter from priority and
// bypassing probation for HIGH. The first scenario pins that priority is
// ignored; the second pins promotion.
TEST_F(S3FifoCacheTest, PriorityIgnoredForPlacement) {
  NewCache(/*capacity*/ 6);
  EXPECT_OK(Insert("h", /*charge*/ 1, nullptr, Cache::Priority::HIGH));
  EXPECT_OK(Insert("l", /*charge*/ 1, nullptr, Cache::Priority::LOW));
  for (int i = 0; i < 4; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(LookupBool("h"));
  EXPECT_TRUE(LookupBool("l"));

  NewCache(/*capacity*/ 6);
  EXPECT_OK(Insert("h2", /*charge*/ 1, nullptr, Cache::Priority::HIGH));
  HitNTimes("h2", 2);
  EXPECT_OK(Insert("l2", /*charge*/ 1, nullptr, Cache::Priority::LOW));
  HitNTimes("l2", 2);
  for (int i = 0; i < 4; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  EXPECT_OK(Insert("y"));
  EXPECT_TRUE(LookupBool("h2"));
  EXPECT_TRUE(LookupBool("l2"));
}

// Rules out an eviction loop that re-reads a queue head, which would spin on
// a pinned head forever.
TEST_F(S3FifoCacheTest, FullyPinnedTerminates) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  HitNTimes("a", 2);
  EXPECT_OK(Insert("b"));
  HitNTimes("b", 2);
  for (int i = 0; i < 8; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  // Promotes a and b and evicts c0, populating both queues.
  EXPECT_OK(Insert("g"));
  EXPECT_EQ(10, cache_->GetOccupancyCount());

  std::vector<std::string> keys = {"a", "b", "g"};
  for (int i = 1; i < 8; i++) {
    keys.push_back("c" + std::to_string(i));
  }
  std::vector<S3FifoHandle*> pinned;
  for (const auto& key : keys) {
    S3FifoHandle* h = Lookup(key);
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
  }
  EXPECT_OK(Insert("h"));
  EXPECT_FALSE(LookupBool("h"));
  EXPECT_EQ(10, cache_->GetOccupancyCount());
  S3FifoHandle* pi = nullptr;
  EXPECT_OK(Insert("i", /*charge*/ 1, &pi));
  ASSERT_NE(nullptr, pi);
  EXPECT_EQ(11, cache_->GetUsage());
  EXPECT_EQ(11, cache_->GetPinnedUsage());

  pinned.push_back(pi);
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
  // Releasing does not erase, even over capacity; the next insert evicts.
  EXPECT_EQ(11, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_OK(Insert("j"));
  EXPECT_EQ(10, cache_->GetUsage());
}

// Both values of use_adaptive_mutex build a working shard and cache. DMutex
// exposes no introspection (and the folly DMutex ignores the flag), so this
// cannot check that the value reaches the shard.
TEST_F(S3FifoCacheTest, UseAdaptiveMutexBothValuesWork) {
  for (bool adaptive : {false, true}) {
    S3FifoCacheShard* shard = static_cast<S3FifoCacheShard*>(
        port::cacheline_aligned_alloc(sizeof(S3FifoCacheShard)));
    Cache::EvictionCallback no_cb;
    new (shard) S3FifoCacheShard(
        /*capacity*/ 10,
        /*strict_capacity_limit*/ false, adaptive, kDontChargeCacheMetadata,
        /*charge_ghost_metadata*/ true, /*allocator*/ nullptr, &no_cb,
        std::make_shared<s3fifo_cache::S3FifoHelperRegistry>());
    EXPECT_OK(shard->Insert("a", kNullUniqueId64x2, nullptr,
                            &kNoopCacheItemHelper, 1, nullptr,
                            Cache::Priority::LOW));
    S3FifoHandle* h = shard->Lookup("a", kNullUniqueId64x2, nullptr, nullptr,
                                    Cache::Priority::LOW, nullptr);
    EXPECT_NE(nullptr, h);
    if (h != nullptr) {
      EXPECT_FALSE(shard->Release(h, true, false));
    }
    shard->~S3FifoCacheShard();
    port::cacheline_aligned_free(shard);

    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 10, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
        kDontChargeCacheMetadata);
    opts.use_adaptive_mutex = adaptive;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
    Cache::Handle* ch = cache->Lookup("a");
    EXPECT_NE(nullptr, ch);
    if (ch != nullptr) {
      cache->Release(ch);
    }
  }
}

// Exceeding the probation budget under total capacity evicts nothing. Once
// resident holds an entry, only the budget sends eviction to probation
// first: the cold head goes on the next pressure, the pass goes on to
// promote a twice-hit entry behind it, and the resident entry survives.
TEST_F(S3FifoCacheTest, ProbationOverBudgetEvictsProbationHead) {
  NewCache(/*capacity*/ 100);
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  EXPECT_OK(Insert("r"));
  HitNTimes("r", 2);
  EXPECT_OK(Insert("x"));
  EXPECT_OK(Insert("a"));
  EXPECT_OK(Insert("b"));
  HitNTimes("b", 2);
  for (int i = 0; i < 11; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  // Probation holds 15, over the budget of 12, but total 15 is under
  // capacity: nothing evicted.
  EXPECT_EQ(15, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(15, cache_->GetUsage());
  ValidateProbationList({"r", "x", "a", "b", "c0", "c1", "c2", "c3", "c4", "c5",
                         "c6", "c7", "c8", "c9", "c10"});
  for (int i = 0; i < 85; i++) {
    EXPECT_OK(Insert("d" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  // Resident is empty, so probation goes first whatever the budget: r is
  // promoted (at freq 0) and x is evicted.
  EXPECT_OK(Insert("y"));
  EXPECT_FALSE(ContainsForTest("x"));
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_FALSE(InProbationForTest("r"));
  // r, at freq 0, would be the first resident victim, but probation (99) is
  // over its budget, so it goes first: a (never hit) is evicted, b is
  // promoted, and c0 is evicted for the rest of e's charge of 2.
  EXPECT_OK(Insert("e", /*charge*/ 2));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_TRUE(ContainsForTest("b"));
  EXPECT_FALSE(InProbationForTest("b"));
  EXPECT_FALSE(ContainsForTest("c0"));
  EXPECT_TRUE(ContainsForTest("c1"));
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_TRUE(ContainsForTest("e"));
  EXPECT_EQ(100, cache_->GetUsage());
}

// With probation under budget, pressure draws from resident first, not
// always from probation.
TEST_F(S3FifoCacheTest, ProbationUnderBudgetDrawsFromResident) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("r"));
  HitNTimes("r", 2);
  for (int i = 0; i < 88; i++) {
    std::string y = "y" + std::to_string(i);
    EXPECT_OK(Insert(y));
    HitNTimes(y, 2);
  }
  EXPECT_OK(Insert("s"));
  for (int i = 0; i < 10; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  // Total is 100; the sweep promotes r and y0..y87 and evicts s.
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_FALSE(ContainsForTest("s"));
  // Probation holds p0..p9 plus t: 11, so x lands it at (not over) the
  // budget.
  EXPECT_EQ(11, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("r"));
  EXPECT_TRUE(ContainsForTest("p0"));
  EXPECT_TRUE(ContainsForTest("x"));
}

// The queue choice counts the probation-bound incoming charge: probation at
// budget draws from probation when the incoming entry would push it over,
// and from resident when it lands exactly at budget.
TEST_F(S3FifoCacheTest, ProbationBudgetCountsIncomingCharge) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 88));
  HitNTimes("big", 2);
  for (int i = 0; i < 12; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  // Promotes big, evicts p0.
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(ContainsForTest("p0"));
  // Probation holds p1..p11 plus t: 12, exactly at budget.
  EXPECT_EQ(12, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(100, cache_->GetUsage());
  // Incoming charge 5 pushes probation to 17: probation pays, p1..p5 go.
  EXPECT_OK(Insert("x", /*charge*/ 5));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(ContainsForTest("p5"));
  EXPECT_TRUE(ContainsForTest("p6"));
  EXPECT_TRUE(ContainsForTest("x"));
  EXPECT_EQ(12, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(100, cache_->GetUsage());

  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 89));
  HitNTimes("big", 2);
  InsertN("p", 11);
  // Promotes big, evicts p0: probation holds 11.
  EXPECT_OK(Insert("t"));
  EXPECT_EQ(11, cache_->TEST_GetProbationUsage());
  // 11 + 1 lands exactly at budget: resident pays.
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_TRUE(ContainsForTest("p1"));
  EXPECT_TRUE(ContainsForTest("x"));
}

// Long-lived pins in probation (cache reservations, pinned index/filter
// blocks) do not count toward the budget: with 13 pins over a budget of 12
// the resident clock still runs, so a stale resident entry is evicted
// rather than the next unpinned probation entry.
TEST_F(S3FifoCacheTest, PinnedProbationEntriesDoNotHoldBudget) {
  NewCache(/*capacity*/ 100);
  std::vector<S3FifoHandle*> pins;
  for (int i = 0; i < 13; i++) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("pin" + std::to_string(i), /*charge*/ 1, &h));
    pins.push_back(h);
  }
  for (int i = 0; i < 80; i++) {
    std::string hot = "h" + std::to_string(i);
    EXPECT_OK(Insert(hot));
    HitNTimes(hot, 2);
  }
  for (int i = 0; i < 7; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  // Resident is empty, so probation goes first: promotes h0..h79, evicts c0.
  EXPECT_OK(Insert("x0"));
  EXPECT_FALSE(ContainsForTest("c0"));
  // Probation holds c1..c6, x0 and the 13 pins: 20 linked, 7 unpinned.
  EXPECT_EQ(20, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(7, cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  // Unpinned probation is within budget, so resident pays: h0 is at freq 0
  // after promotion and is evicted; c1 survives.
  EXPECT_OK(Insert("x1"));
  EXPECT_FALSE(ContainsForTest("h0"));
  EXPECT_TRUE(ContainsForTest("c1"));
  EXPECT_TRUE(ContainsForTest("x1"));
  for (S3FifoHandle* h : pins) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// Promotion moves charge out of probation only; usage and pinned usage
// are unchanged. A pinned bystander keeps pinned usage nonzero across it.
TEST_F(S3FifoCacheTest, PromotionPreservesUsageAndPinnedUsage) {
  NewCache(/*capacity*/ 30);
  S3FifoHandle* pinned = nullptr;
  EXPECT_OK(Insert("pin", /*charge*/ 4, &pinned));
  ASSERT_NE(nullptr, pinned);
  EXPECT_OK(Insert("k", /*charge*/ 10));
  HitNTimes("k", 2);
  EXPECT_OK(Insert("a", /*charge*/ 9));
  EXPECT_OK(Insert("b", /*charge*/ 7));
  EXPECT_EQ(30, cache_->GetUsage());
  EXPECT_EQ(4, cache_->GetPinnedUsage());
  EXPECT_EQ(30, cache_->TEST_GetProbationUsage());
  // Promotes k and evicts a: usage drops by a's charge only; pinned usage
  // holds; probation drops by k's and a's charges and gains d's.
  EXPECT_OK(Insert("d", /*charge*/ 5));
  EXPECT_TRUE(ContainsForTest("k"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_EQ(26, cache_->GetUsage());
  EXPECT_EQ(4, cache_->GetPinnedUsage());
  EXPECT_EQ(16, cache_->TEST_GetProbationUsage());
  EXPECT_FALSE(cache_->Release(pinned, true, false));
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// The probation charge tracks inserts, evictions, promotions, erases
// and overwrites by charge, not entry count.
TEST_F(S3FifoCacheTest, ProbationUsageAccounting) {
  NewCache(/*capacity*/ 100);
  EXPECT_EQ(0, cache_->TEST_GetProbationUsage());
  EXPECT_OK(Insert("a", /*charge*/ 5));
  EXPECT_OK(Insert("b", /*charge*/ 7));
  EXPECT_EQ(12, cache_->TEST_GetProbationUsage());
  HitNTimes("a", 2);
  // Fill to capacity without pressure, then promote a and evict b.
  for (int i = 0; i < 88; i++) {
    EXPECT_OK(Insert("f" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_EQ(100, cache_->TEST_GetProbationUsage());
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(ContainsForTest("b"));
  // a promoted (5 left probation), b evicted (7 left), t entered (1).
  EXPECT_EQ(89, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(94, cache_->GetUsage());
  // Erasing from resident leaves probation alone; erasing from probation
  // drops it.
  Erase("a");
  EXPECT_EQ(89, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(89, cache_->GetUsage());
  Erase("f0");
  EXPECT_EQ(88, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(88, cache_->GetUsage());
  // Overwriting a probation entry swaps its charge.
  Status s = Insert("f1", /*charge*/ 3);
  EXPECT_TRUE(s.IsOkOverwritten());
  EXPECT_EQ(90, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(90, cache_->GetUsage());
}

// The budget tracks capacity up and down; shrinking below the
// probation charge makes the shrink draw probation first.
TEST_F(S3FifoCacheTest, SetCapacityRetracksProbationBudget) {
  NewCache(/*capacity*/ 100);
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  cache_->SetCapacity(200);
  EXPECT_EQ(24, cache_->TEST_GetProbationBudget());
  cache_->SetCapacity(50);
  EXPECT_EQ(6, cache_->TEST_GetProbationBudget());
  EXPECT_OK(Insert("r"));
  HitNTimes("r", 2);
  for (int i = 0; i < 49; i++) {
    EXPECT_OK(Insert("f" + std::to_string(i)));
  }
  EXPECT_EQ(50, cache_->GetUsage());
  // Promotes r, evicts f0.
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_FALSE(ContainsForTest("f0"));
  EXPECT_EQ(49, cache_->TEST_GetProbationUsage());
  cache_->SetCapacity(10);
  EXPECT_EQ(1, cache_->TEST_GetProbationBudget());
  // Shrink draws probation first (over budget): oldest probation entries
  // go, resident r stays.
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_EQ(10, cache_->GetUsage());
  cache_->SetCapacity(100);
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  EXPECT_EQ(10, cache_->GetUsage());
}

// A shrink re-derives the budget before evicting. Probation at 10 is
// under the old budget of 12 but over the new budget of 6, so the shrink
// draws probation first.
TEST_F(S3FifoCacheTest, SetCapacityShrinkUsesFreshBudget) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 90));
  HitNTimes("big", 2);
  for (int i = 0; i < 10; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  // Promotes big, evicts p0.
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(ContainsForTest("p0"));
  // Probation holds p1..p9 plus t: 10.
  EXPECT_EQ(10, cache_->TEST_GetProbationUsage());
  cache_->SetCapacity(50);
  // Fresh budget is 6: probation first, so p1 goes. A stale budget of 12
  // would draw resident first and leave p1 alone.
  EXPECT_FALSE(ContainsForTest("p1"));
}

// The probation entry count, which picks the queue at the occupancy limit,
// matches a walk of the probation queue and the aside list through inserts,
// promotion, eviction, pinned rotation, setting aside, Erase, overwrite and
// release of pins.
TEST_F(S3FifoCacheTest, ProbationEntryCounterMatchesQueue) {
  NewCache(/*capacity*/ 200);
  auto expect_counter_matches = [&](const char* step) {
    SCOPED_TRACE(step);
    EXPECT_EQ(cache_->TEST_CountProbationEntries(),
              cache_->TEST_GetProbationEntries());
  };
  // More pinned entries than one probation pass rotates, so some go aside.
  std::vector<S3FifoHandle*> pins;
  for (int i = 0; i < 70; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pins.push_back(h);
  }
  InsertN("a", 130);
  HitNTimes("a0", 2);
  HitNTimes("a1", 2);
  expect_counter_matches("filled");
  InsertN("b", 50);
  EXPECT_FALSE(InProbationForTest("a0"));
  EXPECT_GT(cache_->GetStats().set_aside, 0);
  expect_counter_matches("evicted");
  Erase("b0");
  expect_counter_matches("erased");
  ASSERT_OK(Insert("b49"));
  expect_counter_matches("overwritten");
  for (S3FifoHandle* h : pins) {
    cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false);
  }
  InsertN("c", 100);
  expect_counter_matches("pins released");
  EXPECT_GT(cache_->TEST_GetProbationEntries(), 0);
}

// SetCapacity folds every thread's pin counts before choosing which queue
// evicts first, so pins another thread's lock-free hits took since the last
// fold are counted.
TEST_F(S3FifoCacheTest, SetCapacityFoldsOtherThreadsPins) {
  PromoteBigOverFullProbation();

  // Another thread pins p1..p15 with lock-free hits, which only its own
  // ReaderSlot records until the shard folds it.
  std::promise<void> pinned;
  std::promise<void> release;
  port::Thread pinner([&] {
    std::vector<S3FifoHandle*> handles;
    for (int i = 1; i <= 15; ++i) {
      handles.push_back(Lookup("p" + std::to_string(i)));
    }
    pinned.set_value();
    release.get_future().wait();
    for (S3FifoHandle* h : handles) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  });
  pinned.get_future().wait();

  // Unpinned probation is 5, under budget, so resident (big) pays. Without
  // the pins it would look like 20 and probation would pay first, evicting
  // p16..p19 and t.
  cache_->SetCapacity(90);
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_TRUE(ContainsForTest("p16"));
  EXPECT_TRUE(ContainsForTest("t"));
  release.set_value();
  pinner.join();
}

// A thread that releases pins another thread's lock-free hits took since
// the last fold reads its own share live, below zero, against others'
// shares from the fold. That must count as nothing pinned, not everything:
// probation (20, all unpinned, against a budget of 12) still pays, and the
// hot resident entry stays.
TEST_F(S3FifoCacheTest, CrossThreadReleaseKeepsProbationPaying) {
  PromoteBigOverFullProbation();
  std::vector<S3FifoHandle*> handles;
  port::Thread pinner([&] {
    for (int i = 1; i <= 15; ++i) {
      handles.push_back(Lookup("p" + std::to_string(i)));
    }
  });
  pinner.join();
  // Released here, before the shard folds the pinner's ReaderSlot.
  for (S3FifoHandle* h : handles) {
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  ASSERT_OK(Insert("x"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(ContainsForTest("p1"));
}

#ifndef NDEBUG
// An insert with a handle and the lock-free Release that ends its pin must
// credit the same place. Both go to the inserting thread's ReaderSlot, so
// the pin nets to zero there and no other thread sees it after the
// Release. Crediting the insert to the shared probation_pinned_usage_
// instead would leave every other thread counting the released pins as
// pinned until the next fold, so they would let resident pay while
// probation is over its budget.
TEST_F(S3FifoCacheTest, InsertPinCreditedToInsertingThread) {
  NewCache(/*capacity*/ 1000);
  // Hit twice, so the first probation pass promotes all 87 to resident.
  for (int i = 0; i < 87; ++i) {
    const std::string key = "hot" + std::to_string(i);
    ASSERT_OK(Insert(key, /*charge*/ 10));
    HitNTimes(key, 2);
  }
  for (int i = 0; i < 13; ++i) {
    ASSERT_OK(Insert("cold" + std::to_string(i), /*charge*/ 10));
  }
  // Full: promotes hot0..hot86 and evicts cold0. Probation holds cold1..
  // cold12 and c13: 130 of charge, over the budget of 12% of 1000.
  ASSERT_OK(Insert("c13", /*charge*/ 10));
  ASSERT_EQ(130, cache_->TEST_GetProbationUsage());
  ASSERT_EQ(120, cache_->TEST_GetProbationBudget());
  for (int i = 0; i < 87; ++i) {
    ASSERT_FALSE(InProbationForTest("hot" + std::to_string(i)));
    HitNTimes("hot" + std::to_string(i), 1);
  }

  std::atomic<int> folds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::FoldSlotsPeriodic:AfterWalk",
      [&](void*) { folds.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  // Erasing an absent key changes nothing but counts toward the periodic
  // fold. Stop right after one, so the 14 inserts below fit before the next
  // (at most one per kReclaimInterval = 16 locked calls).
  for (int i = 0; i < 64 && folds.load() == 0; ++i) {
    Erase("absent");
  }
  ASSERT_EQ(1, folds.load());

  // Each insert finds probation over budget and evicts its head, so
  // probation keeps 130 of charge: cold1..c13 leave, h0..h12 stay.
  port::Thread helper([&] {
    for (int i = 0; i < 13; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("h" + std::to_string(i), /*charge*/ 10, &h));
      ASSERT_NE(nullptr, h);
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  });
  helper.join();
  ASSERT_TRUE(ContainsForTest("h0"));
  ASSERT_EQ(130, cache_->TEST_GetProbationUsage());

  // Nothing is pinned, so probation (130 against 120) pays first and its
  // head h0 goes. 130 of stale pins would make probation look fully pinned
  // (no unpinned charge, so within budget) and send the eviction to resident.
  ASSERT_OK(Insert("x", /*charge*/ 10));
  EXPECT_EQ(1, folds.load());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_FALSE(ContainsForTest("h0"));
  for (int i = 0; i < 87; ++i) {
    EXPECT_TRUE(ContainsForTest("hot" + std::to_string(i))) << i;
  }
}
#endif  // !NDEBUG

// The periodic fold reads the ReaderSlots outside mutex_, then applies its
// reading under the lock: another thread's lock-free pins reach
// folded_slot_sum_ through inserts alone, without SetCapacity or a test
// getter folding.
TEST_F(S3FifoCacheTest, DeferredFoldReachesFoldedSum) {
  NewCache(/*capacity*/ 1000);
  for (int i = 1; i <= 15; ++i) {
    ASSERT_OK(Insert("p" + std::to_string(i)));
  }
  std::promise<void> pinned;
  std::promise<void> release;
  port::Thread pinner([&] {
    std::vector<S3FifoHandle*> handles;
    for (int i = 1; i <= 15; ++i) {
      handles.push_back(Lookup("p" + std::to_string(i)));
    }
    pinned.set_value();
    release.get_future().wait();
    for (S3FifoHandle* h : handles) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  });
  // Checks run only once the pins are taken; the pinner is joined before any
  // failure ends the test.
  const bool pins_taken = pinned.get_future().wait_for(kExpectedEventTimeout) ==
                          std::future_status::ready;
  if (pins_taken) {
    EXPECT_EQ(0, cache_->TEST_GetFoldedSlotSum());
    // Enough locked calls for a fold to be read and then applied.
    for (int i = 0; i < 200; ++i) {
      EXPECT_OK(Insert("x" + std::to_string(i)));
    }
    EXPECT_EQ(15, cache_->TEST_GetFoldedSlotSum());
  }
  release.set_value();
  pinner.join();
  ASSERT_TRUE(pins_taken);
}

#ifndef NDEBUG
// The periodic fold reads every ReaderSlot line, a walk that grows with the
// process's threads, so it must not hold mutex_. Right after the walk, before
// the fold takes the lock to apply its reading, a probe thread tries the
// shard lock: it gets it unless the walk held it. folly's try_lock may fail
// spuriously, so the probe retries; a held lock fails every try.
TEST_F(S3FifoCacheTest, PeriodicFoldRunsOutsideShardLock) {
  NewCache(/*capacity*/ 1000);
  // The first insert allocates this thread's ReaderSlot chunk.
  ASSERT_OK(Insert("p"));
  S3FifoHandle* h = Lookup("p");
  ASSERT_NE(nullptr, h);
  int folds = 0;
  int held = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::FoldSlotsPeriodic:AfterWalk", [&](void*) {
        ++folds;
        bool acquired = false;
        port::Thread probe([this, &acquired] {
          DMutex& mu = cache_->TEST_GetMutex();
          for (int i = 0; i < 1000 && !acquired; ++i) {
#ifdef USE_FOLLY
            auto proxy = mu.try_lock();
            if (proxy) {
              mu.unlock(std::move(proxy));
              acquired = true;
            }
#else
            if (mu.try_lock()) {
              mu.unlock();
              acquired = true;
            }
#endif
            if (!acquired) {
              std::this_thread::yield();
            }
          }
        });
        probe.join();
        if (!acquired) {
          ++held;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < 64; ++i) {
    ASSERT_OK(Insert("k" + std::to_string(i)));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_FALSE(cache_->Release(h, true, false));
  EXPECT_GE(folds, 1);
  EXPECT_EQ(0, held);
}
#endif  // !NDEBUG

// The budget is exact on small capacities, never overflows, and rounds
// to zero (probation-first) on tiny shards.
TEST_F(S3FifoCacheTest, ProbationBudgetArithmetic) {
  NewCache(/*capacity*/ 100);
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  NewCache(/*capacity*/ 99);
  EXPECT_EQ(11, cache_->TEST_GetProbationBudget());
  NewCache(/*capacity*/ 8);
  EXPECT_EQ(0, cache_->TEST_GetProbationBudget());
  // SIZE_MAX = 100q + r (r = 15 with a 64-bit size_t, 95 with a 32-bit
  // one), so floor(12%) is 12q + floor(12r / 100). Raised by SetCapacity,
  // which reserves nothing, so the test does not map a table for SIZE_MAX
  // (Windows commits the whole reservation).
  NewCache(/*capacity*/ 100);
  cache_->SetCapacity(SIZE_MAX);
  size_t q = SIZE_MAX / 100;
  EXPECT_EQ(q * 12 + (SIZE_MAX % 100) * 12 / 100,
            cache_->TEST_GetProbationBudget());
  // capacity * 12 / 100 would wrap here; the split form does not.
  EXPECT_GT(cache_->TEST_GetProbationBudget(), SIZE_MAX / 10);
}

// A shard bounded by its slot table rather than by charge holds far less
// charge than capacity_, and every new key causes occupancy eviction. The
// queue choice there compares probation's entry count with 12% of the
// entries, so the one-time keys that fill the table are paid for by
// probation and a hot set that fits stays resident, whatever the two sets'
// charges. A charge comparison would let small one-time entries hold most of
// the slots while their charge stays under budget, sending every eviction to
// resident first and draining the hot set.
TEST_F(S3FifoCacheTest, OccupancyBoundShardKeepsHotSet) {
  // 1 MiB reserves 16384 homes, so the table stops at 9830 entries.
  auto hot_misses = [this](int hot, size_t hot_charge) {
    NewCache(/*capacity*/ 1 << 20);
    for (int i = 0; i < hot; i++) {
      const std::string key = "h" + std::to_string(i);
      EXPECT_OK(Insert(key, hot_charge));
      HitNTimes(key, 2);
    }
    int misses = 0;
    for (int i = 0; i < 40000; i++) {
      EXPECT_OK(Insert("c" + std::to_string(i)));
      const std::string key = "h" + std::to_string(i % hot);
      if (!LookupBool(key)) {
        ++misses;
        EXPECT_OK(Insert(key, hot_charge));
      }
    }
    EXPECT_EQ(9830, cache_->GetOccupancyCount());
    return misses;
  };
  // Uniform charge 1: the entries hold under 1% of capacity.
  EXPECT_EQ(0, hot_misses(/*hot*/ 2000, /*hot_charge*/ 1));
  EXPECT_LT(cache_->GetUsage(), (size_t{1} << 20) / 100);
  // Hot entries 100 times the one-time ones: 4000 of them hold 400000 of the
  // 1 MiB, and probation's charge (one per entry) stays far under 12% of the
  // charge in the table while its entries take most of the slots.
  EXPECT_EQ(0, hot_misses(/*hot*/ 4000, /*hot_charge*/ 100));
  EXPECT_LT(cache_->GetUsage(), size_t{1} << 20);
}

// The probation budget is 12% of the charge the shard can give entries:
// capacity_ minus the table's metadata charge. It does not change when the
// shard reaches its occupancy limit, where it still decides evictions for
// charge; only occupancy eviction there compares entries (see
// OccupancyBoundShardKeepsHotSet).
TEST_F(S3FifoCacheTest, ProbationBudgetBaseIsEntryCharge) {
  // 1 MiB: 9829 entries are just below the occupancy limit, 9830 at it.
  NewCache(/*capacity*/ 1 << 20);
  for (int i = 0; i < 9829; i++) {
    ASSERT_OK(Insert("k" + std::to_string(i)));
  }
  ASSERT_EQ(9829, cache_->GetOccupancyCount());
  const size_t below = cache_->TEST_GetProbationBudget();
  EXPECT_EQ((size_t{1} << 20) / 100 * 12 + (size_t{1} << 20) % 100 * 12 / 100,
            below);
  ASSERT_OK(Insert("k9829"));
  ASSERT_EQ(9830, cache_->GetOccupancyCount());
  EXPECT_EQ(below, cache_->TEST_GetProbationBudget());

  // Under full metadata charging, an empty shard's usage is the charge of its
  // table and ghost, which the base leaves out.
  NewCache(/*capacity*/ 1 << 20, /*strict_capacity_limit*/ false,
           kFullChargeCacheMetadata);
  const size_t table = cache_->GetUsage();
  ASSERT_GT(table, 0);
  const size_t base = (size_t{1} << 20) - table;
  EXPECT_EQ(base / 100 * 12 + base % 100 * 12 / 100,
            cache_->TEST_GetProbationBudget());
}

// probation_entries_ follows the entries that belong to probation, in its
// queue or set aside, through every way an entry joins, moves within or
// leaves it: insert, pinned rotation, set-aside and return, promotion,
// eviction, Erase of a queued or set-aside entry (pinned or not), and
// EraseUnRefEntries. The unpinned count leaves out exactly the pinned ones.
TEST_F(S3FifoCacheTest, ProbationEntryCountFollowsQueue) {
  NewCache(/*capacity*/ 300);
  auto expect_count_matches = [this](const char* step) {
    SCOPED_TRACE(step);
    EXPECT_EQ(cache_->TEST_CountProbationEntries(),
              cache_->TEST_GetProbationEntries());
  };
  for (int i = 0; i < 300; i++) {
    ASSERT_OK(Insert("p" + std::to_string(i)));
  }
  expect_count_matches("inserted");
  // Pin the oldest 100, more than kPinnedRotationsPerCall, so an eviction
  // pass rotates 64 of them and sets the rest aside.
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 100; i++) {
    S3FifoHandle* h = Lookup("p" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
  }
  EXPECT_EQ(200, cache_->TEST_GetProbationUnpinnedEntries());
  ASSERT_OK(Insert("x0"));
  ASSERT_GT(cache_->TEST_GetAsideSize(), 0);
  expect_count_matches("set aside");
  // Erase a pinned entry in each place, then an unpinned queued one.
  cache_->Erase("p0", S3FifoCacheShard::ComputeHash("p0", 0));
  cache_->Erase("p99", S3FifoCacheShard::ComputeHash("p99", 0));
  cache_->Erase("p150", S3FifoCacheShard::ComputeHash("p150", 0));
  expect_count_matches("erased");
  // Two pinned entries were erased, so 98 of the probation entries are
  // pinned.
  EXPECT_EQ(cache_->TEST_GetProbationEntries() - 98,
            cache_->TEST_GetProbationUnpinnedEntries());
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false);
  }
  EXPECT_EQ(cache_->TEST_GetProbationEntries(),
            cache_->TEST_GetProbationUnpinnedEntries());
  // Hit some entries twice so the next passes promote them, then evict: the
  // aside entries return to probation as they are checked.
  for (int i = 200; i < 230; i++) {
    HitNTimes("p" + std::to_string(i), 2);
  }
  for (int i = 1; i < 400; i++) {
    ASSERT_OK(Insert("x" + std::to_string(i)));
  }
  EXPECT_EQ(0, cache_->TEST_GetAsideSize());
  expect_count_matches("returned, promoted and evicted");
  // An insert with a handle pins its entry; the last Release with
  // erase_if_last_ref (ReleaseLastRefSlow) both unpins and removes it.
  S3FifoHandle* w = nullptr;
  ASSERT_OK(Insert("w", /*charge*/ 1, &w));
  ASSERT_NE(nullptr, w);
  ASSERT_TRUE(InProbationForTest("w"));
  EXPECT_EQ(cache_->TEST_GetProbationEntries() - 1,
            cache_->TEST_GetProbationUnpinnedEntries());
  EXPECT_TRUE(cache_->Release(w, /*useful*/ true, /*erase_if_last_ref*/ true));
  EXPECT_EQ(cache_->TEST_GetProbationEntries(),
            cache_->TEST_GetProbationUnpinnedEntries());
  expect_count_matches("inserted pinned, released with erase");
  cache_->EraseUnRefEntries();
  EXPECT_EQ(0, cache_->TEST_GetProbationEntries());
  expect_count_matches("emptied");
}

// At the occupancy limit the queue choice counts only unpinned probation
// entries, as the charge budget counts only unpinned charge. Pinned entries
// still in the queue (not yet set aside) would otherwise keep probation first,
// and every eviction there would rotate up to kPinnedRotationsPerCall of them
// before freeing a slot.
TEST_F(S3FifoCacheTest, OccupancyLimitSkipsPinnedProbationEntries) {
  // 1 MiB reserves 16384 homes, so the table stops at 9830 entries, and 12%
  // of them is 1179.
  NewCache(/*capacity*/ 1 << 20);
  for (int i = 0; i < 8000; i++) {
    const std::string key = "r" + std::to_string(i);
    ASSERT_OK(Insert(key));
    HitNTimes(key, 2);
  }
  for (int i = 0; i < 1830; i++) {
    ASSERT_OK(Insert("f" + std::to_string(i)));
  }
  ASSERT_EQ(9830, cache_->GetOccupancyCount());
  // At the limit with resident empty: the pass promotes every r and evicts
  // f0, leaving 1830 entries in probation.
  ASSERT_OK(Insert("g"));
  ASSERT_FALSE(LookupBool("f0"));
  ASSERT_EQ(1830, cache_->TEST_GetProbationSize());
  // Pin 1500 of them where no pass has visited them yet: 330 unpinned stay.
  std::vector<S3FifoHandle*> pinned;
  for (int i = 1; i <= 1500; i++) {
    S3FifoHandle* h = Lookup("f" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
  }
  ASSERT_EQ(330, cache_->TEST_GetProbationUnpinnedEntries());
  // 330 unpinned entries plus the incoming one are under 1179: resident
  // evicts first, its oldest entry r0, and probation is not walked.
  ASSERT_OK(Insert("n0"));
  EXPECT_EQ(0, cache_->TEST_GetAsideSize());
  EXPECT_FALSE(LookupBool("r0"));
  EXPECT_TRUE(LookupBool("f1501"));
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false);
  }
}

// An entry larger than the whole probation budget waits in probation like
// any other and is promoted or evicted on its turn; the bound never
// splits, refuses, or spins on it.
TEST_F(S3FifoCacheTest, SingleEntryExceedsProbationBudget) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 20));
  EXPECT_EQ(20, cache_->TEST_GetProbationUsage());
  for (int i = 0; i < 80; i++) {
    EXPECT_OK(Insert("f" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("t"));
  // Resident is empty, so probation goes first; its head, big, is cold and
  // is evicted.
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_TRUE(ContainsForTest("t"));
  EXPECT_EQ(81, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(81, cache_->GetUsage());

  // Twice-hit instead: the same oversized entry promotes to resident.
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 20));
  HitNTimes("big", 2);
  for (int i = 0; i < 80; i++) {
    EXPECT_OK(Insert("f" + std::to_string(i)));
  }
  EXPECT_OK(Insert("t"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(ContainsForTest("f0"));
  EXPECT_EQ(80, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(100, cache_->GetUsage());
}

// With probation fully pinned, eviction terminates: with resident empty it
// evicts nothing; with resident entries it evicts from resident, which goes
// first since pinned probation charge does not count toward the budget, or
// second when the incoming charge alone puts probation over the budget (its
// pass frees nothing).
TEST_F(S3FifoCacheTest, FullyPinnedProbationOverBudgetTerminates) {
  NewCache(/*capacity*/ 100);
  for (int i = 0; i < 100; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->TEST_GetProbationUsage());
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 100; i++) {
    S3FifoHandle* h = Lookup("p" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
  }
  // Probation over budget and fully pinned, resident empty: terminates,
  // evicts nothing, drops the insert.
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("x"));
  EXPECT_EQ(100, cache_->GetUsage());
  for (S3FifoHandle* h : pinned) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());

  // Probation fully pinned with an evictable resident entry: pinned
  // probation charge does not count toward the budget, so resident goes
  // first and covers.
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("r"));
  HitNTimes("r", 2);
  for (int i = 0; i < 99; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("t"));
  // Promotes r, evicts p0.
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_FALSE(ContainsForTest("p0"));
  std::vector<S3FifoHandle*> pinned2;
  for (int i = 1; i < 99; i++) {
    S3FifoHandle* h = Lookup("p" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    pinned2.push_back(h);
  }
  S3FifoHandle* ht = Lookup("t");
  ASSERT_NE(nullptr, ht);
  pinned2.push_back(ht);
  // Probation holds 99, all pinned, so its unpinned charge (0) is within
  // the budget; resident r is unpinned.
  EXPECT_EQ(99, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(0, cache_->TEST_GetProbationUnpinnedUsage());
  const uint64_t rotations = cache_->GetStats().pinned_rotations;
  const uint64_t set_aside = cache_->GetStats().set_aside;
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("r"));
  EXPECT_TRUE(ContainsForTest("p1"));
  // No probation pass ran.
  EXPECT_EQ(rotations, cache_->GetStats().pinned_rotations);
  EXPECT_EQ(set_aside, cache_->GetStats().set_aside);
  for (S3FifoHandle* h : pinned2) {
    cache_->Release(h, true, false);
  }

  // Probation fully pinned again, but the incoming entry's charge (13) is
  // over the budget of 12 by itself, so probation goes first: its pass
  // rotates 64 pinned entries, sets the other 23 aside and frees nothing,
  // and resident covers by evicting r.
  NewCache(/*capacity*/ 100);
  EXPECT_EQ(12, cache_->TEST_GetProbationBudget());
  EXPECT_OK(Insert("r", /*charge*/ 13));
  HitNTimes("r", 2);
  for (int i = 0; i < 87; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i)));
  }
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("t"));
  // Resident is empty, so probation goes first: promotes r, evicts p0.
  EXPECT_FALSE(InProbationForTest("r"));
  EXPECT_TRUE(ContainsForTest("r"));
  EXPECT_FALSE(ContainsForTest("p0"));
  std::vector<S3FifoHandle*> pinned3;
  for (int i = 1; i < 87; i++) {
    S3FifoHandle* h = Lookup("p" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    pinned3.push_back(h);
  }
  ht = Lookup("t");
  ASSERT_NE(nullptr, ht);
  pinned3.push_back(ht);
  EXPECT_EQ(87, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(0, cache_->TEST_GetProbationUnpinnedUsage());
  const uint64_t rotations3 = cache_->GetStats().pinned_rotations;
  const uint64_t set_aside3 = cache_->GetStats().set_aside;
  EXPECT_OK(Insert("x", /*charge*/ 13));
  EXPECT_EQ(rotations3 + 64, cache_->GetStats().pinned_rotations);
  EXPECT_EQ(set_aside3 + 23, cache_->GetStats().set_aside);
  EXPECT_FALSE(ContainsForTest("r"));
  EXPECT_TRUE(ContainsForTest("x"));
  EXPECT_TRUE(ContainsForTest("p1"));
  EXPECT_EQ(100, cache_->GetUsage());
  for (S3FifoHandle* h : pinned3) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
}

// When resident, tried first, frees nothing and the probation fallback only
// promotes, the resident pass runs again, with and without
// strict_capacity_limit and with an insert that takes a handle. See also
// ResidentRetriedAfterProbationPromotes.
TEST_F(S3FifoCacheTest, ProbationFallbackPromotionRetriesResident) {
  for (bool strict : {true, false}) {
    SCOPED_TRACE("strict=" + std::to_string(strict));
    NewCache(/*capacity*/ 100, strict);
    EXPECT_OK(Insert("r", /*charge*/ 89));
    HitNTimes("r", 2);
    EXPECT_OK(Insert("s", /*charge*/ 11));
    // Promotes r, evicts s.
    EXPECT_OK(Insert("t"));
    Erase("t");
    S3FifoHandle* hr = Lookup("r");
    ASSERT_NE(nullptr, hr);
    EXPECT_OK(Insert("p", /*charge*/ 10));
    HitNTimes("p", 2);
    ASSERT_FALSE(InProbationForTest("r"));
    ASSERT_EQ(10, cache_->TEST_GetProbationUsage());
    ASSERT_EQ(99, cache_->GetUsage());

    // Probation stays within its budget of 12, so resident is tried first
    // and frees nothing; the probation fallback only promotes p, so the
    // resident pass must run again to evict it.
    S3FifoHandle* hx = nullptr;
    EXPECT_OK(Insert("x", /*charge*/ 2, &hx));
    EXPECT_NE(nullptr, hx);
    EXPECT_LE(cache_->GetUsage(), 100);
    EXPECT_FALSE(ContainsForTest("p"));
    if (hx != nullptr) {
      cache_->Release(hx, true, false);
    }
    cache_->Release(hr, true, false);
  }
}

// A probation fallback that promotes entries but frees too little runs the
// resident pass again: the promoted entry, unpinned at freq 0, makes room.
// See also ProbationFallbackPromotionRetriesResident.
TEST_F(S3FifoCacheTest, ResidentRetriedAfterProbationPromotes) {
  NewCache(/*capacity*/ 86, /*strict_capacity_limit*/ true);
  EXPECT_OK(Insert("r", 80));
  HitNTimes("r", 2);
  EXPECT_OK(Insert("s", 6));
  // Promotes r and evicts s.
  EXPECT_OK(Insert("t", 1));
  Erase("t");
  S3FifoHandle* hr = Lookup("r");
  ASSERT_NE(nullptr, hr);
  EXPECT_OK(Insert("p", 5));
  HitNTimes("p", 2);
  EXPECT_OK(Insert("c", 1));
  // Probation (6) is within budget (10), so resident goes first and frees
  // nothing (r is pinned). Probation promotes p and evicts c, freeing 1 of
  // the 2 needed; resident then evicts p.
  S3FifoHandle* hx = nullptr;
  EXPECT_OK(Insert("x", 2, &hx));
  ASSERT_NE(nullptr, hx);
  EXPECT_FALSE(ContainsForTest("p"));
  EXPECT_LE(cache_->GetUsage(), 86);
  EXPECT_FALSE(cache_->Release(hx, true, false));
  EXPECT_FALSE(cache_->Release(hr, true, false));
}

// With every entry pinned eviction returns at once; releasing one entry,
// in either queue, must make it evictable again.
TEST_F(S3FifoCacheTest, ReleasedEntryEvictableInFullyPinnedShard) {
  NewCache(/*capacity*/ 10);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 10; ++i) {
    S3FifoHandle* h = nullptr;
    EXPECT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("x"));
  EXPECT_FALSE(cache_->Release(pinned[3], true, false));
  EXPECT_OK(Insert("y"));
  EXPECT_TRUE(ContainsForTest("y"));
  EXPECT_FALSE(ContainsForTest("p3"));
  for (int i = 0; i < 10; ++i) {
    if (i != 3) {
      cache_->Release(pinned[i], true, false);
    }
  }

  NewCache(/*capacity*/ 10);
  for (int i = 0; i < 9; ++i) {
    EXPECT_OK(Insert("r" + std::to_string(i)));
    HitNTimes("r" + std::to_string(i), 2);
  }
  EXPECT_OK(Insert("s"));
  // Promotes r0..r8, evicts s.
  EXPECT_OK(Insert("t"));
  Erase("t");
  pinned.clear();
  for (int i = 0; i < 9; ++i) {
    S3FifoHandle* h = Lookup("r" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    ASSERT_FALSE(InProbationForTest("r" + std::to_string(i)));
    pinned.push_back(h);
  }
  EXPECT_FALSE(cache_->Release(pinned[4], true, false));
  EXPECT_OK(Insert("y", /*charge*/ 2));
  EXPECT_TRUE(ContainsForTest("y"));
  EXPECT_FALSE(ContainsForTest("r4"));
  for (int i = 0; i < 9; ++i) {
    if (i != 4) {
      cache_->Release(pinned[i], true, false);
    }
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

// A configured secondary cache wraps the primary instead of failing.
TEST_F(S3FifoCacheTest, SecondaryCacheWrapped) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 10, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  opts.secondary_cache =
      CompressedSecondaryCacheOptions(/*capacity*/ 1000, /*num_shard_bits*/ 0,
                                      /*strict_capacity_limit*/ false, 0.5)
          .MakeSharedSecondaryCache();
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_OK(cache->Insert("a", nullptr, &kNoopCacheItemHelper, 1));
  Cache::Handle* h = cache->Lookup("a");
  EXPECT_NE(nullptr, h);
  if (h != nullptr) {
    cache->Release(h);
  }
}

// A probation victim re-inserted lands in resident, so the same
// pressure that evicted it once no longer does. Resident holds only a, so
// probation stays over budget and every eviction draws from probation.
TEST_F(S3FifoCacheTest, GhostReadmitsProbationVictimToResident) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("a"));
  InsertN("c", 99);
  EXPECT_EQ(100, cache_->GetUsage());
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("a"));
  // Evicts c0; a goes to resident.
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  // A full probation's worth of cold inserts: in probation, a would go.
  InsertN("d", 100);
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_EQ(100, cache_->GetUsage());
}

// A resident victim is not remembered and re-enters probation, while a
// probation victim from the same run is readmitted to resident.
TEST_F(S3FifoCacheTest, GhostIgnoresResidentVictims) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 88));
  HitNTimes("big", 2);
  EXPECT_OK(Insert("a"));
  HitNTimes("a", 2);
  InsertN("p", 11);
  EXPECT_EQ(100, cache_->GetUsage());
  // Promotes big and a, evicts p0 from probation.
  EXPECT_OK(Insert("t"));
  EXPECT_FALSE(ContainsForTest("p0"));
  EXPECT_EQ(11, cache_->TEST_GetProbationUsage());
  HitNTimes("big", 1);
  // u lands probation at budget: resident first. big spends its hit; a is
  // evicted.
  EXPECT_OK(Insert("u"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(InProbationForTest("a"));
  EXPECT_OK(Insert("p0"));
  EXPECT_TRUE(ContainsForTest("p0"));
  EXPECT_FALSE(InProbationForTest("p0"));
}

// Readmission consumes the ghost. After a is readmitted and then
// evicted from resident, a third insert goes to probation.
TEST_F(S3FifoCacheTest, GhostForgetsReadmittedKey) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 87));
  HitNTimes("big", 2);
  EXPECT_OK(Insert("a"));
  InsertN("p", 12);
  EXPECT_EQ(100, cache_->GetUsage());
  // Promotes big, evicts a from probation.
  EXPECT_OK(Insert("t"));
  EXPECT_FALSE(ContainsForTest("a"));
  // Evicts p0; a is readmitted to resident.
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  EXPECT_EQ(12, cache_->TEST_GetProbationUsage());
  HitNTimes("big", 1);
  // p0 is readmitted to resident, so it does not count against the budget:
  // resident first. big spends its hit; a is evicted.
  EXPECT_OK(Insert("p0"));
  EXPECT_FALSE(InProbationForTest("p0"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(InProbationForTest("a"));
}

// A record left stale by readmission must not drop a newer record of the same
// key when it reaches the head of the ghost queue.
TEST_F(S3FifoCacheTest, GhostStaleRecordKeepsNewerRecord) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  InsertN("c", 9);
  // Evicts a. Ghost: [a].
  EXPECT_OK(Insert("x"));
  // Evicts c0, then readmits a. Ghost: [stale a, c0].
  EXPECT_OK(Insert("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  Erase("a");
  Erase("x");
  for (int i = 1; i < 9; i++) {
    Erase("c" + std::to_string(i));
  }
  EXPECT_EQ(0, cache_->GetUsage());
  EXPECT_OK(Insert("a"));
  // e9 evicts a from probation. Ghost: [stale a, c0, a].
  InsertN("e", 10);
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_EQ(3, cache_->TEST_GetGhostSize());
  for (int i = 3; i < 10; i++) {
    Erase("e" + std::to_string(i));
  }
  // Evicts e0 with 3 entries in the table: the count bound drops the stale
  // record, then the charge bound of 2 drops c0.
  cache_->SetCapacity(2);
  EXPECT_EQ(2, cache_->TEST_GetGhostSize());
  cache_->SetCapacity(10);
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
}

// Under a long unique-key workload the ghost queue holds exactly as
// many keys as the shard holds entries, and follows the shard when it
// shrinks.
TEST_F(S3FifoCacheTest, GhostBoundedByOccupancy) {
  NewCache(/*capacity*/ 100);
  InsertN("k", 10000);
  EXPECT_EQ(100, cache_->GetOccupancyCount());
  EXPECT_EQ(100, cache_->TEST_GetGhostSize());
  cache_->SetCapacity(50);
  InsertN("j", 10000);
  EXPECT_EQ(50, cache_->GetOccupancyCount());
  EXPECT_EQ(50, cache_->TEST_GetGhostSize());
}

// The ghost queue keeps its bound after SetCapacity lowers capacity, even
// when the shrink evicts nothing, not only when the next victim is recorded.
// The count bound follows the table, which erases do not shrink while it
// holds entries, so the charge bound (3 records of charge 1) is the one the
// cut tightens.
TEST_F(S3FifoCacheTest, GhostBoundHoldsAfterCapacityShrink) {
  NewCache(/*capacity*/ 10);
  InsertN("a", 10);
  // Evicts a0..a5 from probation; their keys go to the ghost.
  InsertN("b", 6);
  ASSERT_EQ(6, cache_->TEST_GetGhostSize());
  // Erasing adds no victims, so the ghost keeps its six keys.
  for (int i = 6; i < 10; ++i) {
    Erase("a" + std::to_string(i));
  }
  for (int i = 0; i < 4; ++i) {
    Erase("b" + std::to_string(i));
  }
  ASSERT_EQ(2, cache_->GetOccupancyCount());
  ASSERT_EQ(6, cache_->TEST_GetGhostSize());
  // Usage 2 fits capacity 3, so nothing is evicted and no ghost recorded;
  // the trim alone brings the ghost within the bound.
  cache_->SetCapacity(3);
  EXPECT_EQ(2, cache_->GetOccupancyCount());
  EXPECT_EQ(3, cache_->TEST_GetGhostSize());
}

// One insert that evicts many entries keeps the older ghosts: the count bound
// follows what the table holds, not the occupancy each victim lowers. 200
// unit keys leave k0..k99 remembered; a charge-50 insert evicts k100..k149,
// and the ghost keeps the newest 100 records, k50..k149.
TEST_F(S3FifoCacheTest, GhostKeepsHistoryAcrossBulkEviction) {
  NewCache(/*capacity*/ 100);
  InsertN("k", 200);
  ASSERT_EQ(100, cache_->TEST_GetGhostSize());
  EXPECT_OK(Insert("big", /*charge*/ 50));
  EXPECT_EQ(51, cache_->GetOccupancyCount());
  EXPECT_EQ(100, cache_->TEST_GetGhostSize());
  // k49 was dropped by the trim; its insert evicts k150, which drops k50.
  EXPECT_OK(Insert("k49"));
  EXPECT_TRUE(InProbationForTest("k49"));
  EXPECT_OK(Insert("k98"));
  EXPECT_TRUE(ContainsForTest("k98"));
  EXPECT_FALSE(InProbationForTest("k98"));
}

// A remembered key's insert takes its ghost record after its own eviction,
// which can trim that record: the ghost is at its bound of 10 records with
// a's the oldest, so recording the victim x0 drops a's and a goes to
// probation.
TEST_F(S3FifoCacheTest, GhostOwnEvictionTrimsOwnRecord) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  InsertN("c", 9);
  // Victims a, c0..c8: the ghost holds 10 records, a the oldest.
  InsertN("x", 10);
  ASSERT_EQ(10, cache_->TEST_GetGhostSize());
  // Evicts x0, whose record trims a's.
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(InProbationForTest("a"));
  EXPECT_EQ(10, cache_->TEST_GetGhostSize());
}

// An overwrite whose own eviction takes the key's old copy from probation
// remembers that key, and the new copy consumes the record as any re-insert
// of a probation victim does: it goes to resident, and after an Erase the
// key is forgotten, so the next insert goes to probation. A record left
// behind would send a later insert of the key to resident.
TEST_F(S3FifoCacheTest, GhostOverwriteTakesOwnVictimRecord) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  InsertN("c", 9);
  // Full, a at the probation head: the overwrite evicts a's old copy.
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  Erase("a");
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(InProbationForTest("a"));
}

// Stats::ghost_readmissions counts the inserts the ghost queue sends to
// resident, per shard and summed by S3FifoCache::GetStats.
TEST_F(S3FifoCacheTest, StatsCountGhostReadmissions) {
  NewCache(/*capacity*/ 10);
  InsertN("a", 10);
  // a0..a2 leave probation never hit, remembered by the ghost.
  InsertN("b", 3);
  ASSERT_FALSE(ContainsForTest("a0"));
  EXPECT_EQ(0, cache_->GetStats().ghost_readmissions);
  EXPECT_OK(Insert("a0"));
  EXPECT_OK(Insert("a1"));
  EXPECT_FALSE(InProbationForTest("a0"));
  EXPECT_EQ(2, cache_->GetStats().ghost_readmissions);

  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 10, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 11; ++i) {
    ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, /*charge*/ 1));
  }
  ASSERT_OK(cache->Insert("k0", nullptr, &kNoopCacheItemHelper, /*charge*/ 1));
  EXPECT_EQ(
      1, static_cast<S3FifoCache*>(cache.get())->GetStats().ghost_readmissions);
}

// Under kFullChargeCacheMetadata the ghost ring and index count toward usage
// with the slot table they are sized from: with every entry pinned, usage is
// the pinned charge plus the table plus the bytes the ghost allocated. The
// ghost grows with the table, so a strict cache never goes over capacity for
// it.
TEST_F(S3FifoCacheTest, GhostChargedAsTableMetadata) {
  for (bool strict : {false, true}) {
    SCOPED_TRACE(strict ? "strict" : "not strict");
    NewCache(/*capacity*/ 1 << 20, strict, kFullChargeCacheMetadata);
    // Pinned usage includes each pinned entry's share of the table
    // (TableChargeFor(1)), which the table's charge also covers.
    auto expect_usage_counts_ghost = [this](size_t pinned_entries) {
      EXPECT_GT(cache_->TEST_GetGhostBytes(), 0);
      EXPECT_EQ(
          cache_->GetUsage(),
          cache_->GetPinnedUsage() -
              pinned_entries * S3FifoCacheShard::TableChargeFor(1) +
              S3FifoCacheShard::TableChargeFor(cache_->GetTableAddressCount()) +
              cache_->TEST_GetGhostBytes());
    };
    expect_usage_counts_ghost(0);
    const size_t empty_ghost = cache_->TEST_GetGhostBytes();
    std::vector<S3FifoHandle*> pinned;
    for (int i = 0; i < 3000; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 100, &h));
      pinned.push_back(h);
      ASSERT_LE(cache_->GetUsage(), size_t{1} << 20);
    }
    expect_usage_counts_ghost(pinned.size());
    EXPECT_GT(cache_->TEST_GetGhostBytes(), empty_ghost);
    for (S3FifoHandle* h : pinned) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
    // Unpinned and evicting: still within capacity under the strict limit.
    for (int i = 0; i < 20000; ++i) {
      ASSERT_OK(Insert("m" + std::to_string(i), /*charge*/ 100));
      if (strict) {
        ASSERT_LE(cache_->GetUsage(), size_t{1} << 20);
      }
    }
    EXPECT_GT(cache_->TEST_GetGhostSize(), 0);
  }
}

// With charge_ghost_metadata off the ghost still records victims and is sized
// from the table, but its bytes stay out of usage: usage is the entries'
// charge plus the slot table alone, after inserts and after a clear.
TEST_F(S3FifoCacheTest, GhostChargeOptionOffLeavesGhostOutOfUsage) {
  for (bool charge_ghost : {false, true}) {
    SCOPED_TRACE(charge_ghost ? "ghost charged" : "ghost not charged");
    NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kFullChargeCacheMetadata,
             charge_ghost);
    auto expected_meta = [&] {
      return S3FifoCacheShard::TableChargeFor(cache_->GetTableAddressCount()) +
             (charge_ghost ? cache_->TEST_GetGhostBytes() : 0);
    };
    std::vector<S3FifoHandle*> pinned;
    for (int i = 0; i < 3000; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 100, &h));
      pinned.push_back(h);
    }
    ASSERT_GT(cache_->TEST_GetGhostBytes(), 0);
    // Pinned usage includes each pinned entry's share of the table
    // (TableChargeFor(1)), which expected_meta() also covers.
    EXPECT_EQ(cache_->GetUsage(),
              cache_->GetPinnedUsage() -
                  pinned.size() * S3FifoCacheShard::TableChargeFor(1) +
                  expected_meta());
    for (S3FifoHandle* h : pinned) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
    for (int i = 0; i < 20000; ++i) {
      ASSERT_OK(Insert("m" + std::to_string(i), /*charge*/ 100));
    }
    EXPECT_GT(cache_->TEST_GetGhostSize(), 0);
    cache_->EraseUnRefEntries();
    EXPECT_EQ(cache_->GetUsage(), expected_meta());
  }
}

// A table out of free slots grows past slots that entries erased while pinned
// still hold (InsertItem step 6). When that growth step is large (above 1/16
// of the capacity, as a ghost ring doubling is for small entries) and does not
// fit, the insert evicts one entry, as step 4 does, and grows only if the step
// then fits (a small step evicts for the whole step; see
// NonStrictKeepsCachingPinnedInsertsPastCapacity). A step that doubles the
// ghost ring is charged for the whole new ring, so evicting for all of it
// would flush the shard. Here a 130,000-byte shard
// of 16-byte entries parks at such a step (step 4 cannot afford it); with 700
// entries pinned and erased, a refill runs into step 6. No insert takes away
// more than a few entries.
TEST_F(S3FifoCacheTest, GrowthPastHeldSlotsEvictsOneEntry) {
  auto key = [](const std::string& prefix, int i) {
    std::string k = prefix + std::to_string(i);
    k.resize(16, '_');
    return k;
  };
  for (bool strict : {false, true}) {
    SCOPED_TRACE(strict ? "strict" : "not strict");
    NewCache(/*capacity*/ 130000, strict, kFullChargeCacheMetadata);
    for (int i = 0; i < 5000; ++i) {
      ASSERT_OK(Insert(key("f", i), /*charge*/ 16));
    }
    std::vector<S3FifoHandle*> pinned;
    for (int i = 4999; i >= 0 && pinned.size() < 700; --i) {
      S3FifoHandle* h = Lookup(key("f", i));
      if (h != nullptr) {
        pinned.push_back(h);
        Erase(key("f", i));
      }
    }
    ASSERT_EQ(700, pinned.size());
    size_t largest_drop = 0;
    for (int i = 0; i < 3000; ++i) {
      const size_t before = cache_->GetOccupancyCount();
      ASSERT_OK(Insert(key("r", i), /*charge*/ 16));
      const size_t after = cache_->GetOccupancyCount();
      if (after < before) {
        largest_drop = std::max(largest_drop, before - after);
      }
    }
    EXPECT_LE(largest_drop, 3);
    EXPECT_GT(cache_->GetOccupancyCount(), 900);
    for (S3FifoHandle* h : pinned) {
      cache_->Release(h, true, false);
    }
  }
}

// Held slots (700 entries pinned and erased) and a large growth step, as in
// GrowthPastHeldSlotsEvictsOneEntry, with entries left to evict. An overwrite
// in step 6 runs the same one-entry eviction as a new key, so it grows past
// capacity only when that eviction freed nothing: new inserts alternating with
// overwrites of the previous key keep usage within capacity, and no new insert
// is dropped, strict or not.
TEST_F(S3FifoCacheTest, OverwriteAtLargeStepEvictsWhenItCan) {
  auto key = [](const std::string& prefix, int i) {
    std::string k = prefix + std::to_string(i);
    k.resize(16, '_');
    return k;
  };
  for (bool strict : {false, true}) {
    SCOPED_TRACE(strict ? "strict" : "not strict");
    NewCache(/*capacity*/ 130000, strict, kFullChargeCacheMetadata);
    for (int i = 0; i < 5000; ++i) {
      ASSERT_OK(Insert(key("f", i), /*charge*/ 16));
    }
    std::vector<S3FifoHandle*> pinned;
    for (int i = 4999; i >= 0 && pinned.size() < 700; --i) {
      S3FifoHandle* h = Lookup(key("f", i));
      if (h != nullptr) {
        pinned.push_back(h);
        Erase(key("f", i));
      }
    }
    ASSERT_EQ(700, pinned.size());
    size_t peak = 0;
    int new_dropped = 0;
    int overwrites = 0;
    for (int i = 0; i < 2000; ++i) {
      ASSERT_OK(Insert(key("r", i), /*charge*/ 16));
      new_dropped += ContainsForTest(key("r", i)) ? 0 : 1;
      peak = std::max(peak, cache_->GetUsage());
      if (i > 0 && ContainsForTest(key("r", i - 1))) {
        ++overwrites;
        ASSERT_OK(Insert(key("r", i - 1), /*charge*/ 16));
        peak = std::max(peak, cache_->GetUsage());
      }
    }
    EXPECT_GT(overwrites, 1000);
    EXPECT_LE(peak, size_t{130000});
    EXPECT_EQ(0, new_dropped);
    for (S3FifoHandle* h : pinned) {
      cache_->Release(h, true, false);
    }
  }
}

#ifndef NDEBUG
// When step 6's eviction for an overwrite takes the old entry itself (here the
// overwritten key is the probation head), the insert looks the key up again and
// continues as a new key: the old entry goes through the eviction callback, as
// when step 2 evicts it, and the key ends up cached at most once, with
// occupancy matching the entries in the table.
TEST_F(S3FifoCacheTest, OverwriteWhoseOldIsEvictedContinuesAsNewKey) {
  auto key = [](const std::string& prefix, int i) {
    std::string k = prefix + std::to_string(i);
    k.resize(16, '_');
    return k;
  };
  NewCache(/*capacity*/ 130000, /*strict*/ false, kFullChargeCacheMetadata);
  for (int i = 0; i < 5000; ++i) {
    ASSERT_OK(Insert(key("f", i), /*charge*/ 16));
  }
  std::vector<S3FifoHandle*> pinned;
  for (int i = 4999; i >= 0 && pinned.size() < 700; --i) {
    S3FifoHandle* h = Lookup(key("f", i));
    if (h != nullptr) {
      pinned.push_back(h);
      Erase(key("f", i));
    }
  }
  ASSERT_EQ(700, pinned.size());
  int old_evicted = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::InsertItem:OverwrittenEntryEvicted",
      [&](void*) { ++old_evicted; });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(Insert(key("r", i), /*charge*/ 16));
    S3FifoHandle* fifo = nullptr;
    cache_->TEST_GetProbationList(&fifo);
    S3FifoHandle* head = cache_->TEST_Next(fifo);
    if (head == fifo) {
      continue;
    }
    UniqueId64x2 buf;
    const std::string k = cache_->KeyOf(head, &buf).ToString();
    ASSERT_OK(Insert(k, /*charge*/ 16));
    size_t entries = 0;
    size_t copies = 0;
    size_t state = 0;
    while (state != SIZE_MAX) {
      cache_->ApplyToSomeEntries(
          [&](const Slice& ek, Cache::ObjectPtr, size_t,
              const Cache::CacheItemHelper*) {
            ++entries;
            copies += ek.ToString() == k ? 1 : 0;
          },
          /*average_entries_per_lock*/ 1000, &state);
    }
    ASSERT_LE(copies, 1);
    ASSERT_EQ(entries, cache_->GetOccupancyCount());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_GT(old_evicted, 0);
  EXPECT_TRUE(cache_->TEST_FreeListMatchesTable());
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
}
#endif  // !NDEBUG

// Without strict_capacity_limit, a shard over capacity because its entries
// are pinned keeps caching new pinned inserts: the table grows past capacity
// (unless usage_ would wrap), since eviction cannot make room. Without
// metadata charge a step costs nothing. Under kFullChargeCacheMetadata the
// table, and the ghost ring with it, keeps growing with the pinned entries, so
// a later ring doubling is charged more than 1/16 of the capacity even for
// 400-byte entries: there the one-entry eviction frees nothing, and the table
// grows as for a small step. 4,000 inserts pass the 1024-to-2048 and
// 2048-to-4096 ring doublings and stay below the table's limit of 4,096.
TEST_F(S3FifoCacheTest, NonStrictKeepsCachingPinnedInsertsPastCapacity) {
  struct Case {
    CacheMetadataChargePolicy policy;
    size_t capacity;
    size_t charge;
    int inserts;
  };
  for (const Case& c : {Case{kDontChargeCacheMetadata, 100, 10, 1000},
                        Case{kFullChargeCacheMetadata, 256 << 10, 400, 1000},
                        Case{kFullChargeCacheMetadata, 256 << 10, 400, 4000},
                        Case{kFullChargeCacheMetadata, 256 << 10, 16, 4000}}) {
    SCOPED_TRACE((c.policy == kFullChargeCacheMetadata ? "full charge, "
                                                       : "no charge, ") +
                 std::to_string(c.charge) + " x " + std::to_string(c.inserts));
    NewCache(c.capacity, /*strict*/ false, c.policy);
    std::vector<S3FifoHandle*> handles;
    for (int i = 0; i < c.inserts; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("p" + std::to_string(i), c.charge, &h));
      ASSERT_NE(nullptr, h);
      handles.push_back(h);
    }
    const S3FifoCacheShard::Stats stats = cache_->GetStats();
    EXPECT_EQ(0, stats.table_full_standalone);
    EXPECT_EQ(0, stats.reclaim_wait_standalone);
    EXPECT_EQ(c.inserts, cache_->GetOccupancyCount());
    EXPECT_GT(cache_->GetUsage(), c.capacity);
    for (S3FifoHandle* h : handles) {
      cache_->Release(h, true, false);
    }
  }
}

// The same holds for overwrites of a pinned entry: the old copy stays pinned
// and keeps its slot, so repeated overwrites of one key with a handle take the
// table through step 6 like new inserts. An overwrite runs step 6's eviction
// too; with every entry it reaches pinned, it frees nothing, so at a large step
// it grows as an insert whose one-entry eviction freed nothing does. 4,000
// overwrites of charge 16 under kFullChargeCacheMetadata pass the ring
// doublings whose steps exceed 1/16 of the 256 KiB capacity.
TEST_F(S3FifoCacheTest, NonStrictKeepsCachingPinnedOverwritesPastCapacity) {
  for (size_t charge : {size_t{16}, size_t{400}}) {
    SCOPED_TRACE("charge " + std::to_string(charge));
    NewCache(/*capacity*/ 256 << 10, /*strict*/ false,
             kFullChargeCacheMetadata);
    std::vector<S3FifoHandle*> handles;
    for (int i = 0; i < 4000; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("k", charge, &h));
      ASSERT_NE(nullptr, h);
      handles.push_back(h);
    }
    const S3FifoCacheShard::Stats stats = cache_->GetStats();
    EXPECT_EQ(0, stats.table_full_standalone);
    EXPECT_EQ(0, stats.reclaim_wait_standalone);
    EXPECT_EQ(1, cache_->GetOccupancyCount());
    EXPECT_GT(cache_->GetUsage(), size_t{256 << 10});
    for (S3FifoHandle* h : handles) {
      cache_->Release(h, true, false);
    }
  }
}

// A small growth step in step 6 (at most 1/16 of the capacity) that does not
// fit evicts for the whole step, so under strict_capacity_limit the table
// grows and the insert is cached. Here 1,000-byte entries fill a 1,000,000-byte
// shard, and then tiny entries are inserted with a handle and erased while
// pinned, so they hold slots for almost no charge. The table runs out of slots
// at the 1024-to-2048 ghost ring doubling, a step of about 49 KB: more than
// one large entry's charge, less than 1/16 of the capacity. Evicting one entry
// there would leave the step unaffordable and hand inserts out uncached.
TEST_F(S3FifoCacheTest, SmallGrowthStepEvictsForWholeStep) {
  NewCache(/*capacity*/ 1000000, /*strict*/ true, kFullChargeCacheMetadata);
  auto key = [](const std::string& prefix, int i) {
    std::string k = prefix + std::to_string(i);
    k.resize(16, '_');
    return k;
  };
  for (int i = 0; i < 3000; ++i) {
    ASSERT_OK(Insert(key("b", i), /*charge*/ 1000));
  }
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 3000; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert(key("t", i), /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
    Erase(key("t", i));
  }
  const S3FifoCacheShard::Stats stats = cache_->GetStats();
  EXPECT_EQ(0, stats.table_full_standalone);
  EXPECT_LE(cache_->GetUsage(), 1000000);
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
}

// Under strict_capacity_limit the table grows only when the growth step fits.
// With the ghost not charged, room for the table's share of the step is
// enough, even for a step that also doubles the ghost ring.
TEST_F(S3FifoCacheTest, GhostChargeOptionOffStrictGrowthNeedsOnlyTableRoom) {
  NewCache(/*capacity*/ 1 << 20, /*strict*/ true, kFullChargeCacheMetadata,
           /*charge_ghost_metadata*/ false);
  std::vector<S3FifoHandle*> handles;
  size_t entry_charge = 0;
  // 2 pinned entries: the 3rd takes the 4-home table past its 3/5 load
  // factor and grows it by one home.
  for (int i = 0; i < 2; ++i) {
    const size_t before = cache_->GetUsage();
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 1, &h));
    entry_charge = cache_->GetUsage() - before;
    handles.push_back(h);
  }
  ASSERT_EQ(4, cache_->GetTableAddressCount());
  ASSERT_GT(S3FifoCacheShard::GhostChargeFor(5),
            S3FifoCacheShard::GhostChargeFor(4));
  const size_t capacity = cache_->GetUsage() + entry_charge +
                          S3FifoCacheShard::TableChargeFor(5) -
                          S3FifoCacheShard::TableChargeFor(4);
  cache_->SetCapacity(capacity);
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("k2", /*charge*/ 1, &h));
  handles.push_back(h);
  EXPECT_EQ(5, cache_->GetTableAddressCount());
  EXPECT_EQ(capacity, cache_->GetUsage());
  for (S3FifoHandle* p : handles) {
    EXPECT_FALSE(cache_->Release(p, true, false));
  }
}

// An entry that fits beside the initial table but not beside the table and
// ghost never fits when the ghost is charged: the insert evicts nothing for
// it, so the cached entries stay and it is not cached. With the ghost not
// charged it fits once they are evicted. The key is 16 bytes, so it is stored
// in the slot and adds no heap-key charge.
TEST_F(S3FifoCacheTest, GhostChargeOptionDecidesNeverFits) {
  const std::string key = "big_entry_key_16";
  ASSERT_EQ(16, key.size());
  for (bool charge_ghost : {false, true}) {
    SCOPED_TRACE(charge_ghost ? "ghost charged" : "ghost not charged");
    NewCache(/*capacity*/ 1000, /*strict*/ true, kFullChargeCacheMetadata,
             charge_ghost);
    ASSERT_OK(Insert("s0"));
    ASSERT_OK(Insert("s1"));
    ASSERT_EQ(4, cache_->GetTableAddressCount());
    ASSERT_GT(S3FifoCacheShard::GhostChargeFor(4), 0);
    EXPECT_OK(
        Insert(key, /*charge*/ 1000 - S3FifoCacheShard::TableChargeFor(4)));
    EXPECT_EQ(!charge_ghost, ContainsForTest(key));
    EXPECT_EQ(charge_ghost, ContainsForTest("s0"));
    EXPECT_EQ(charge_ghost, ContainsForTest("s1"));
  }
}

#ifndef NDEBUG
// The early refusal before Reclaim counts the ghost: a strict insert that fits
// beside the initial table but not beside the table and its charged ghost is
// refused without scanning the process's readers, even with a retired slot
// waiting for reclamation.
TEST_F(S3FifoCacheTest, GhostChargedNeverFittingInsertScansNoReaders) {
  const std::string key = "big_entry_key_16";
  ASSERT_EQ(16, key.size());
  NewCache(/*capacity*/ 1000, /*strict*/ true, kFullChargeCacheMetadata,
           /*charge_ghost*/ true);
  ASSERT_OK(Insert("s0"));
  ASSERT_OK(Insert("s1"));
  ASSERT_EQ(4, cache_->GetTableAddressCount());
  // Retired slot waiting: an erased entry's slot is retired after the shard
  // mutex is released.
  Erase("s0");
  std::atomic<int> scans{0};
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::OldestAnnouncedEpoch",
      [&](void*) { scans.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  EXPECT_OK(Insert(key, /*charge*/ 1000 - S3FifoCacheShard::TableChargeFor(4)));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(0, scans.load());
  EXPECT_FALSE(ContainsForTest(key));
  EXPECT_TRUE(ContainsForTest("s1"));

  // An insert that fits beside the initial table and ghost but not beside a
  // grown table and its ghost does scan, with a retired slot waiting: only a
  // shrink after its eviction could make room. So the probe above still fires.
  constexpr size_t kCapacity = 64 << 10;
  NewCache(kCapacity, /*strict*/ true, kFullChargeCacheMetadata,
           /*charge_ghost*/ true);
  InsertN("m", 100);
  Erase("m0");
  ASSERT_GT(S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount()),
            S3FifoCacheShard::MetaChargeFor(4));
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::OldestAnnouncedEpoch",
      [&](void*) { scans.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  EXPECT_OK(Insert(key, kCapacity - S3FifoCacheShard::MetaChargeFor(4)));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_GE(scans.load(), 1);
}
#endif  // !NDEBUG

// Homes added as room for retired slots (GrowForRetiredSlots) do not raise the
// ghost's record bound: in a small full table that grew room, the bound
// stays what the load factor gives the shard's entries, as without the room.
// (Records a readmission consumed keep their place but no charge, so the
// record bound, not the charge bound, can decide what the ghost remembers.)
TEST_F(S3FifoCacheTest, RetiredSlotRoomDoesNotRaiseGhostBound) {
  constexpr size_t kCapacity = size_t{4} << 20;
  constexpr size_t kCharge = size_t{256} << 10;
  for (CacheMetadataChargePolicy policy :
       {kDontChargeCacheMetadata, kFullChargeCacheMetadata}) {
    SCOPED_TRACE(policy);
    NewCache(kCapacity, /*strict*/ false, policy);
    for (int i = 0; i < 2000; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i), kCharge));
    }
    // The room is in use: the load factor alone keeps about 26 homes for
    // these 15 or 16 entries, which bounds the ghost at their count.
    const size_t entries = cache_->GetOccupancyCount();
    ASSERT_GT(cache_->GetTableAddressCount(), 40);
    EXPECT_LE(cache_->TEST_GetGhostCountBound(), entries + 1);
    EXPECT_GE(cache_->TEST_GetGhostCountBound(), entries);
  }
  // When the entries grow into the room, the load factor needs those homes
  // and they count toward the bound again, which then keeps that size as the
  // entries leave, as for a table that grew for them.
  NewCache(kCapacity, /*strict*/ false, kDontChargeCacheMetadata);
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(Insert("k" + std::to_string(i), kCharge));
  }
  ASSERT_GT(cache_->GetTableAddressCount(), 40);
  constexpr size_t kSmall = size_t{160} << 10;
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(Insert("s" + std::to_string(i), kSmall));
  }
  const size_t peak = cache_->GetOccupancyCount();
  ASSERT_GT(peak, 20);
  for (int i = 0; i < 200; ++i) {
    Erase("s" + std::to_string(i));
  }
  EXPECT_LT(cache_->GetOccupancyCount(), 5);
  EXPECT_GE(cache_->TEST_GetGhostCountBound(), peak - 1);
}

// Without metadata charging nothing is charged for the table or the ghost,
// whatever charge_ghost_metadata says.
TEST_F(S3FifoCacheTest, GhostChargeOptionIgnoredWithoutMetadataCharge) {
  for (bool charge_ghost : {false, true}) {
    SCOPED_TRACE(charge_ghost ? "ghost charged" : "ghost not charged");
    NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kDontChargeCacheMetadata,
             charge_ghost);
    for (int i = 0; i < 100; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i), /*charge*/ 100));
    }
    EXPECT_EQ(100 * 100, cache_->GetUsage());
  }
}

// S3FifoCacheOptions::charge_ghost_metadata reaches every shard: an empty
// two-shard cache charges each shard's initial table, plus its initial ghost
// only when the option is on.
TEST_F(S3FifoCacheTest, GhostChargeOptionReachesShards) {
  NewCache(/*capacity*/ 1 << 19);
  const size_t initial_homes = cache_->GetTableAddressCount();
  const size_t table = S3FifoCacheShard::TableChargeFor(initial_homes);
  const size_t ghost = S3FifoCacheShard::GhostChargeFor(initial_homes);
  for (bool charge_ghost : {false, true}) {
    SCOPED_TRACE(charge_ghost ? "ghost charged" : "ghost not charged");
    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 1 << 20, /*num_shard_bits*/ 1,
        /*strict_capacity_limit*/ false, kFullChargeCacheMetadata);
    opts.charge_ghost_metadata = charge_ghost;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    EXPECT_EQ(2 * (table + (charge_ghost ? ghost : 0)), cache->GetUsage());
  }
}

// GetPrintableOptions shows charge_ghost_metadata, which decides whether
// the ghost counts toward usage.
TEST_F(S3FifoCacheTest, PrintableOptionsShowChargeGhostMetadata) {
  for (bool charge_ghost : {false, true}) {
    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 1 << 20, /*num_shard_bits*/ 1,
        /*strict_capacity_limit*/ false, kFullChargeCacheMetadata);
    opts.charge_ghost_metadata = charge_ghost;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    const std::string expected = std::string("    charge_ghost_metadata: ") +
                                 (charge_ghost ? "1" : "0") + "\n";
    EXPECT_NE(std::string::npos, cache->GetPrintableOptions().find(expected))
        << cache->GetPrintableOptions();
  }
}

// The figures the charge_ghost_metadata comment quotes: 24 to under 48 bytes
// of ghost per entry the table holds at its load factor, about 71 bytes of
// table per entry, and at most 1.5 MiB of ghost per shard.
TEST_F(S3FifoCacheTest, GhostChargeOptionCommentFigures) {
  for (size_t homes = 4; homes <= S3FifoCacheShard::kMaxLength; ++homes) {
    const size_t entries = homes * 3 / 5;
    const size_t ghost = S3FifoCacheShard::GhostChargeFor(homes);
    ASSERT_GE(ghost, 24 * entries) << homes;
    ASSERT_LT(ghost, 48 * entries) << homes;
  }
  const size_t max_entries = S3FifoCacheShard::kMaxLength * 3 / 5;
  EXPECT_EQ(71, S3FifoCacheShard::TableChargeFor(S3FifoCacheShard::kMaxLength) /
                    max_entries);
  EXPECT_EQ(size_t{3} << 19,
            S3FifoCacheShard::GhostChargeFor(S3FifoCacheShard::kMaxLength));
}

// A key readmitted from the ghost with a handle joins resident, so its pin
// is not counted as pinned probation charge, neither when inserted nor when
// released lock-free.
TEST_F(S3FifoCacheTest, GhostReadmissionWithHandleIsNotProbationPin) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("a"));
  InsertN("c", 99);
  EXPECT_OK(Insert("x"));
  ASSERT_FALSE(ContainsForTest("a"));
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("a", /*charge*/ 1, &h));
  ASSERT_FALSE(InProbationForTest("a"));
  EXPECT_EQ(cache_->TEST_GetProbationUsage(),
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_FALSE(
      cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
  EXPECT_EQ(cache_->TEST_GetProbationUsage(),
            cache_->TEST_GetProbationUnpinnedUsage());
}

// A probation victim larger than the shard (admitted over capacity with a
// handle, without strict_capacity_limit) is not remembered: its record could
// never fit the ghost's charge bound, and recording it would drop every
// other record first.
TEST_F(S3FifoCacheTest, OversizedProbationVictimKeepsGhost) {
  NewCache(/*capacity*/ 100);
  InsertN("k", 100);
  InsertN("m", 50);
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("big", /*charge*/ 150, &h));
  EXPECT_FALSE(
      cache_->Release(h, /*useful*/ true, /*erase_if_last_ref*/ false));
  const size_t ghost = cache_->TEST_GetGhostSize();
  ASSERT_GE(ghost, 50);
  // Evicts "big" from probation. The emptied shard's table shrinks, and the
  // ghost's count bound with it, so only the oldest records may go.
  EXPECT_OK(Insert("z"));
  ASSERT_FALSE(ContainsForTest("big"));
  EXPECT_GT(cache_->TEST_GetGhostSize(), 0);
  EXPECT_LE(cache_->TEST_GetGhostSize(), ghost);
  EXPECT_OK(Insert("m49"));
  EXPECT_FALSE(InProbationForTest("m49"));
}

// EraseUnRefEntries leaves no entry, so the table shrinks to its initial
// homes and the ghost with it: keys evicted before the clear are forgotten
// and come back through probation.
TEST_F(S3FifoCacheTest, EraseUnRefEntriesShrinksGhostWithTable) {
  NewCache(/*capacity*/ 100);
  InsertN("k", 100);
  // Evicts k0..k99 from probation, remembering them.
  InsertN("m", 100);
  ASSERT_GT(cache_->TEST_GetGhostSize(), 2);
  cache_->EraseUnRefEntries();
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_LE(cache_->TEST_GetGhostSize(),
            S3FifoCacheShard::GhostRingLengthFor(4));
  EXPECT_OK(Insert("k0"));
  EXPECT_TRUE(InProbationForTest("k0"));
}

// A readmitted key's record stops counting toward the ghost's charge bound
// at once, not only when it reaches the ring head. 880 small entries in
// resident; L0..L8 (charge 100) evicted in turn, L5 readmitted, then L9 and
// L10 evicted: 11 records of which 10 are live, 1000 of charge, which fits
// capacity, so L0 is still remembered.
TEST_F(S3FifoCacheTest, GhostReadmissionReleasesCharge) {
  NewCache(/*capacity*/ 1000);
  for (int i = 0; i < 880; i++) {
    const std::string r = "r" + std::to_string(i);
    EXPECT_OK(Insert(r));
    HitNTimes(r, 2);
  }
  // L1 promotes every r and evicts L0; each later L evicts the one before.
  for (int i = 0; i < 10; i++) {
    EXPECT_OK(Insert("L" + std::to_string(i), /*charge*/ 100));
  }
  ASSERT_EQ(9, cache_->TEST_GetGhostSize());
  // A ghost hit: resident pays (r0..r79), L5 goes to resident.
  EXPECT_OK(Insert("L5", /*charge*/ 100));
  EXPECT_FALSE(InProbationForTest("L5"));
  // Each evicts the L before it from probation: L9, then L10.
  EXPECT_OK(Insert("L10", /*charge*/ 100));
  EXPECT_OK(Insert("L11", /*charge*/ 100));
  EXPECT_EQ(11, cache_->TEST_GetGhostSize());
  EXPECT_OK(Insert("L0", /*charge*/ 100));
  EXPECT_TRUE(ContainsForTest("L0"));
  EXPECT_FALSE(InProbationForTest("L0"));

  // Readmission after the insert's own eviction changed the ghost: a's insert
  // evicts c0 from probation and records it, then takes a's record.
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  InsertN("c", 9);
  EXPECT_OK(Insert("x"));
  ASSERT_EQ(1, cache_->TEST_GetGhostCharge());
  EXPECT_OK(Insert("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  // Records: a (consumed) and c0.
  EXPECT_EQ(2, cache_->TEST_GetGhostSize());
  EXPECT_EQ(1, cache_->TEST_GetGhostCharge());
}

// A slotless insert (a charge of 4 GiB or more, handed out standalone) adds
// nothing to probation, so it does not count toward the queue choice: with
// probation's small entries under budget, resident pays for it. Counting it
// would empty probation first.
TEST_F(S3FifoCacheTest, SlotlessInsertDoesNotCountTowardProbation) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kGiB = size_t{1} << 30;
  // Raised by SetCapacity, which reserves nothing, so the test does not
  // map a large table (Windows commits the whole reservation).
  NewCache(/*capacity*/ kMiB);
  cache_->SetCapacity(8 * kGiB);
  EXPECT_OK(Insert("r1", 3686 * kMiB));
  HitNTimes("r1", 2);
  EXPECT_OK(Insert("r2", 3686 * kMiB));
  HitNTimes("r2", 2);
  EXPECT_OK(Insert("a", 8 * kGiB - 2 * 3686 * kMiB));
  // Promotes r1 and r2, evicts a.
  EXPECT_OK(Insert("b", kMiB));
  ASSERT_FALSE(InProbationForTest("r1"));
  ASSERT_FALSE(InProbationForTest("r2"));
  for (int i = 0; i < 10; i++) {
    EXPECT_OK(Insert("p" + std::to_string(i), kMiB));
  }
  S3FifoHandle* h = nullptr;
  EXPECT_OK(Insert("huge", 5 * kGiB, &h));
  ASSERT_NE(nullptr, h);
  // Resident paid: r1 and r2 are gone, probation is intact.
  EXPECT_FALSE(ContainsForTest("r1"));
  EXPECT_FALSE(ContainsForTest("r2"));
  EXPECT_TRUE(ContainsForTest("b"));
  for (int i = 0; i < 10; i++) {
    EXPECT_TRUE(ContainsForTest("p" + std::to_string(i)));
  }
  EXPECT_TRUE(cache_->Release(h, true, false));
}

// At the occupancy limit each new key causes occupancy eviction (step 5),
// and the queue choice there counts the incoming entry when it adds to
// probation. A 64 KiB shard holds 1228 entries, 12% of which is 147.36. With
// 1200 promoted keys resident would leave probation under that share, so
// resident pays until a stream of cold keys settles with 147 entries in
// probation; without the incoming one, at 148.
TEST_F(S3FifoCacheTest, OccupancyEvictionCountsIncomingEntry) {
  NewCache(/*capacity*/ 64 << 10);
  for (int i = 0; i < 1200; i++) {
    const std::string h = "h" + std::to_string(i);
    EXPECT_OK(Insert(h));
    HitNTimes(h, 2);
  }
  InsertN("c", 5000);
  ASSERT_EQ(1228, cache_->GetOccupancyCount());
  EXPECT_EQ(147, cache_->TEST_GetProbationSize());
}

// A zero-charge entry still takes a slot and joins probation, so at the
// occupancy limit the queue choice counts it as an incoming probation entry,
// as it counts a charged one: the same stream of cold keys, at charge 0,
// settles with 147 probation entries (148 if it were not counted).
TEST_F(S3FifoCacheTest, OccupancyEvictionCountsZeroChargeIncomingEntry) {
  NewCache(/*capacity*/ 64 << 10);
  for (int i = 0; i < 1200; i++) {
    const std::string h = "h" + std::to_string(i);
    EXPECT_OK(Insert(h));
    HitNTimes(h, 2);
  }
  for (int i = 0; i < 5000; i++) {
    EXPECT_OK(Insert("c" + std::to_string(i), /*charge*/ 0));
  }
  ASSERT_EQ(1228, cache_->GetOccupancyCount());
  EXPECT_EQ(147, cache_->TEST_GetProbationSize());
}

// The entry comparison at the occupancy limit decides only occupancy
// eviction (policy step 5). An eviction for charge in a shard that is at the
// occupancy limit and full by charge still compares charges, so probation
// pays for a cold arrival while it is over its charge budget. A 64 KiB shard
// holds 1228 entries; here 1100 resident entries of charge 40 and 128 cold
// probation entries of charge 160 (2.6x the 7864 budget) fill it to 64,480.
// A cold insert of 2000 then must free 944, and probation pays it with 6
// entries (960); by entry count (129 of 1228, under 12%) resident would pay
// with 24 entries.
TEST_F(S3FifoCacheTest, OccupancyLimitChargeEvictionComparesCharge) {
  NewCache(/*capacity*/ 64 << 10);
  for (int i = 0; i < 1100; i++) {
    const std::string r = "r" + std::to_string(i);
    ASSERT_OK(Insert(r, /*charge*/ 40));
    HitNTimes(r, 2);
  }
  // 128 cold entries fill the table to its occupancy limit; the 129th causes
  // occupancy eviction, which promotes every r (resident was empty) and evicts
  // p0.
  for (int i = 0; i < 129; i++) {
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 160));
  }
  ASSERT_EQ(1228, cache_->GetOccupancyCount());
  ASSERT_EQ(128, cache_->TEST_GetProbationSize());
  ASSERT_EQ(128 * 160, cache_->TEST_GetProbationUsage());
  ASSERT_EQ(1100 * 40 + 128 * 160, cache_->GetUsage());
  ASSERT_OK(Insert("big", /*charge*/ 2000));
  int resident_left = 0;
  for (int i = 0; i < 1100; i++) {
    resident_left += ContainsForTest("r" + std::to_string(i)) ? 1 : 0;
  }
  int probation_left = 0;
  for (int i = 1; i < 129; i++) {
    probation_left += ContainsForTest("p" + std::to_string(i)) ? 1 : 0;
  }
  EXPECT_EQ(1100, resident_left);
  EXPECT_EQ(128 - 6, probation_left);
  EXPECT_TRUE(ContainsForTest("big"));
}

// A remembered key's own insert finds the table emptied, so step 3 shrinks
// it, here only down to a slot still held by an erased pinned entry: the ring
// keeps its length (no resize), while the smaller table's count bound trims
// the oldest records, k0's among them. The insert takes its record only
// after that trim, so k0 goes to probation.
TEST_F(S3FifoCacheTest, GhostRecheckSeesShrinkTrim) {
  NewCache(/*capacity*/ 100);
  // Victims k0..k99: 100 records in a 128-slot ring, k0 the oldest.
  InsertN("k", 200);
  ASSERT_EQ(100, cache_->TEST_GetGhostSize());
  // Pin an entry whose slot keeps 111 to 149 homes, whose ring is still 128
  // slots but whose count bound is under 100.
  S3FifoHandle* pinned = nullptr;
  std::string pinned_key;
  for (int i = 100; i < 200 && pinned == nullptr; ++i) {
    const std::string key = "k" + std::to_string(i);
    S3FifoHandle* h = Lookup(key);
    ASSERT_NE(nullptr, h);
    const size_t slot = cache_->TEST_IndexOf(h);
    if (slot >= 112 && slot <= 150) {
      pinned = h;
      pinned_key = key;
    } else {
      cache_->Release(h, true, false);
    }
  }
  ASSERT_NE(nullptr, pinned);
  for (int i = 100; i < 200; ++i) {
    Erase("k" + std::to_string(i));
  }
  ASSERT_EQ(0, cache_->GetOccupancyCount());
  const size_t ghost_bytes = cache_->TEST_GetGhostBytes();
  EXPECT_OK(Insert("k0"));
  EXPECT_LT(cache_->GetTableAddressCount(), 160);
  EXPECT_EQ(ghost_bytes, cache_->TEST_GetGhostBytes());
  EXPECT_LT(cache_->TEST_GetGhostSize(), 100);
  EXPECT_TRUE(InProbationForTest("k0"));
  EXPECT_TRUE(cache_->Release(pinned, true, false));
}

// The ghost ring keeps the newest records across growth and a wrap of the
// ring: after 100 probation victims with room for 40, the newest victim is
// readmitted to resident and one dropped earlier is not.
TEST_F(S3FifoCacheTest, GhostRingWrapsKeepingNewestRecords) {
  NewCache(/*capacity*/ 40);
  InsertN("k", 40);
  InsertN("m", 100);
  // Victims k0..k39 then m0..m59; the ghost remembers m20..m59.
  EXPECT_EQ(40, cache_->TEST_GetGhostSize());
  EXPECT_OK(Insert("m59"));
  EXPECT_TRUE(ContainsForTest("m59"));
  EXPECT_FALSE(InProbationForTest("m59"));
  EXPECT_OK(Insert("m19"));
  EXPECT_TRUE(InProbationForTest("m19"));
}

// The ghost is keyed on 32 bits of the key's hash (GhostHash), so a different
// key with a remembered hash is readmitted to resident, at freq 0.
TEST_F(S3FifoCacheTest, GhostHashCollisionAdmitsToResident) {
  NewCache(/*capacity*/ 10);
  constexpr UniqueId64x2 kHash = {12345, 0};
  auto insert_with_hash = [&](const std::string& key) {
    return cache_->Insert(key, kHash, nullptr, &kNoopCacheItemHelper, 1,
                          nullptr, Cache::Priority::LOW);
  };
  EXPECT_OK(insert_with_hash("a"));
  InsertN("c", 9);
  // Evicts a, remembering kHash.
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_OK(insert_with_hash("b"));
  EXPECT_TRUE(ContainsForTest("b"));
  EXPECT_FALSE(InProbationForTest("b"));
}

// A placeholder insert (zero charge, kNoopCacheItemHelper), as
// CacheWithSecondaryAdapter uses to record recent use, neither takes nor
// leaves a ghost: readmission credit waits for the real entry.
TEST_F(S3FifoCacheTest, GhostIgnoresPlaceholderInserts) {
  NewCache(/*capacity*/ 10);
  EXPECT_OK(Insert("a"));
  InsertN("c", 9);
  // Evicts a, remembering it.
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_OK(Insert("a", /*charge*/ 0));
  EXPECT_TRUE(InProbationForTest("a"));
  Erase("a");
  EXPECT_OK(Insert("a"));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
}

// Under kFullChargeCacheMetadata a key that is not 16 bytes is charged as
// metadata, so a placeholder's total charge is not 0. Insert and probation
// eviction must still both treat it as a placeholder: it neither takes nor
// leaves a ghost.
TEST_F(S3FifoCacheTest, GhostIgnoresPlaceholderWithChargedHeapKey) {
  NewCache(/*capacity*/ 8192, /*strict*/ false, kFullChargeCacheMetadata);
  int filler = 0;
  // Inserts charge-100 entries until key is evicted; returns whether it was.
  auto fill_until_evicted = [&](const std::string& key) {
    for (int i = 0; i < 1000 && ContainsForTest(key); ++i) {
      EXPECT_OK(Insert("f" + std::to_string(filler++), /*charge*/ 100));
    }
    return !ContainsForTest(key);
  };
  // Insert side: a remembered key inserted as a placeholder stays in
  // probation and leaves the ghost for the real entry.
  EXPECT_OK(Insert("a", /*charge*/ 100));
  ASSERT_TRUE(fill_until_evicted("a"));
  EXPECT_OK(Insert("a", /*charge*/ 0));
  EXPECT_TRUE(InProbationForTest("a"));
  Erase("a");
  EXPECT_OK(Insert("a", /*charge*/ 100));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  // Eviction side: a placeholder evicted from probation leaves no ghost, so
  // the real entry starts in probation.
  EXPECT_OK(Insert("p", /*charge*/ 0));
  ASSERT_TRUE(fill_until_evicted("p"));
  EXPECT_OK(Insert("p", /*charge*/ 100));
  EXPECT_TRUE(InProbationForTest("p"));
}

// End to end through the Cache interface: a key read once per scan longer
// than the cache misses forever without the ghost queue. With it, the
// second miss lands in resident and every later read hits despite scans.
TEST_F(S3FifoCacheTest, GhostKeepsSlowReuseKeyAcrossScans) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 100, /*num_shard_bits*/ 0, /*strict_capacity_limit*/ false,
      kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  auto access = [&](const std::string& key) {
    Cache::Handle* h = cache->Lookup(key);
    if (h != nullptr) {
      cache->Release(h);
      return true;
    }
    EXPECT_OK(cache->Insert(key, nullptr, &kNoopCacheItemHelper, 1));
    return false;
  };
  int hits = 0;
  int scanned = 0;
  for (int round = 0; round < 5; round++) {
    if (access("hot")) {
      hits++;
    }
    for (int i = 0; i < 150; i++) {
      EXPECT_FALSE(access("s" + std::to_string(scanned++)));
    }
  }
  // Misses in rounds 0 and 1, hits in rounds 2 to 4.
  EXPECT_EQ(3, hits);
}

// Friend of S3FifoGhostIndex: forwards its test-only members.
class S3FifoGhostIndexTest : public testing::Test {
 protected:
  using S3FifoGhostIndex = s3fifo_cache::S3FifoGhostIndex;
  static void Reset(S3FifoGhostIndex* index, size_t max_entries) {
    index->Reset(max_entries);
  }
  static size_t Home(const S3FifoGhostIndex& index, uint32_t hash) {
    return index.Home(hash);
  }
  static bool Erase(S3FifoGhostIndex* index, uint32_t hash) {
    return index->Erase(hash);
  }
  // Sizes the index for max_entries as a shard's ring resize does.
  template <typename Remap>
  static void Resize(S3FifoGhostIndex* index, size_t max_entries, Remap remap) {
    const int bits = S3FifoGhostIndex::BitsFor(max_entries);
    index->Rehash(S3FifoGhostIndex::EmptyTable(bits), bits, remap);
  }
};

// The ghost index (open addressing, backward-shift deletion) agrees with a
// map under random sets, erases and resizes, including overwrites and
// clusters, with every position it reports the last one set for its hash.
TEST_F(S3FifoGhostIndexTest, MatchesReferenceMap) {
  const uint64_t seed = static_cast<uint64_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed " + std::to_string(seed));
  Random64 rnd(seed);
  for (uint32_t universe : {uint32_t{40}, uint32_t{0}}) {
    S3FifoGhostIndex index;
    std::unordered_map<uint32_t, uint32_t> ref;
    size_t max_entries = 16;
    Reset(&index, max_entries);
    for (int op = 0; op < 200000; op++) {
      const uint32_t hash = universe
                                ? static_cast<uint32_t>(rnd.Uniform(universe))
                                : static_cast<uint32_t>(rnd.Next());
      const uint64_t kind = rnd.Uniform(10);
      if (kind < 5) {
        if (ref.size() < max_entries || ref.count(hash) > 0) {
          const uint32_t pos = static_cast<uint32_t>(rnd.Uniform(1u << 20));
          index.Set(hash, pos);
          ref[hash] = pos;
        }
      } else if (kind < 8) {
        EXPECT_EQ(ref.erase(hash) > 0, Erase(&index, hash));
      } else if (kind < 9) {
        const size_t i = index.Find(hash);
        auto it = ref.find(hash);
        ASSERT_EQ(it != ref.end(), i != S3FifoGhostIndex::kNotFound);
        if (i != S3FifoGhostIndex::kNotFound) {
          EXPECT_EQ(it->second, index.PosAt(i));
          if (rnd.OneIn(2)) {
            index.EraseAt(i);
            ref.erase(it);
          }
        }
      } else if (max_entries < 1024 && rnd.OneIn(500)) {
        // Grow, remapping every position as a ring doubling does.
        max_entries *= 2;
        Resize(&index, max_entries, [](uint32_t pos) { return pos ^ 1u; });
        for (auto& kv : ref) {
          kv.second ^= 1u;
        }
      }
      ASSERT_EQ(ref.size(), index.size());
    }
    for (const auto& kv : ref) {
      const size_t i = index.Find(kv.first);
      ASSERT_NE(S3FifoGhostIndex::kNotFound, i);
      EXPECT_EQ(kv.second, index.PosAt(i));
    }
  }
}

// Erasing from the middle of a cluster keeps every entry behind it, from
// the same home and from the next one, findable.
TEST_F(S3FifoGhostIndexTest, EraseKeepsClusterFindable) {
  S3FifoGhostIndex index;
  Reset(&index, 16);
  std::vector<uint32_t> same_home;
  std::vector<uint32_t> next_home;
  const size_t home = Home(index, 0);
  for (uint32_t h = 1; same_home.size() < 4 || next_home.size() < 2; h++) {
    if (Home(index, h) == home && same_home.size() < 4) {
      same_home.push_back(h);
    } else if (Home(index, h) == home + 1 && next_home.size() < 2) {
      next_home.push_back(h);
    }
  }
  uint32_t pos = 0;
  for (uint32_t h : same_home) {
    index.Set(h, pos++);
  }
  for (uint32_t h : next_home) {
    index.Set(h, pos++);
  }
  EXPECT_TRUE(Erase(&index, same_home[1]));
  EXPECT_TRUE(Erase(&index, same_home[0]));
  EXPECT_EQ(S3FifoGhostIndex::kNotFound, index.Find(same_home[0]));
  EXPECT_EQ(S3FifoGhostIndex::kNotFound, index.Find(same_home[1]));
  pos = 0;
  for (uint32_t h : same_home) {
    if (h != same_home[0] && h != same_home[1]) {
      ASSERT_NE(S3FifoGhostIndex::kNotFound, index.Find(h));
      EXPECT_EQ(pos, index.PosAt(index.Find(h)));
    }
    pos++;
  }
  for (uint32_t h : next_home) {
    ASSERT_NE(S3FifoGhostIndex::kNotFound, index.Find(h));
    EXPECT_EQ(pos++, index.PosAt(index.Find(h)));
  }
  EXPECT_EQ(4u, index.size());
}

// The ghost ring can grow after its head has wrapped, once a raised capacity
// lets the shard, and so the ghost bound, grow. Index entries must move with
// their records: keys trimmed after the growth are forgotten, and the newest
// victim is still remembered.
TEST_F(S3FifoCacheTest, GhostRingGrowthAfterWrapKeepsPositions) {
  NewCache(/*capacity*/ 20);
  InsertN("a", 20);
  // Victims a0..a19 and b0..b39; the ghost remembers b20..b39, and its head
  // (sequence 40) has wrapped the 32-record ring (position 8).
  InsertN("b", 60);
  ASSERT_EQ(20, cache_->TEST_GetGhostSize());
  cache_->SetCapacity(200);
  InsertN("c", 180);
  // Victims b40..b59 and c0..c179 grow the ghost to 200 records (the ring
  // doubles three times, first with its head at sequence 40), and the trim
  // then drops b20..b39.
  InsertN("d", 200);
  ASSERT_EQ(200, cache_->TEST_GetGhostSize());
  EXPECT_OK(Insert("b30"));
  EXPECT_TRUE(InProbationForTest("b30"));
  EXPECT_OK(Insert("c179"));
  EXPECT_TRUE(ContainsForTest("c179"));
  EXPECT_FALSE(InProbationForTest("c179"));
}

// An entry larger than the whole probation budget inserts when the
// shard has room, takes its room from probation first and from resident
// only for the remainder, then waits in probation over budget and is
// decided on its turn. If the queue choice ignored the incoming charge,
// resident would pay for all 20.
TEST_F(S3FifoCacheTest, OversizedEntryPaidByProbationFirst) {
  for (bool strict : {false, true}) {
    NewCache(/*capacity*/ 100, strict);
    for (int i = 0; i < 8; i++) {
      std::string r = "r" + std::to_string(i);
      EXPECT_OK(Insert(r, /*charge*/ 11));
      HitNTimes(r, 2);
    }
    InsertN("p", 12);
    // Promotes r0..r7, evicts p0: probation holds 12, at budget.
    EXPECT_OK(Insert("t"));
    EXPECT_EQ(12, cache_->TEST_GetProbationUsage());
    S3FifoHandle* h = nullptr;
    EXPECT_OK(Insert("x", /*charge*/ 20, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(cache_->Release(h, true, false));
    // Probation's 12 went first; resident covered the other 8 with r0.
    EXPECT_FALSE(ContainsForTest("p11"));
    EXPECT_FALSE(ContainsForTest("t"));
    EXPECT_FALSE(ContainsForTest("r0"));
    EXPECT_TRUE(ContainsForTest("r1"));
    EXPECT_EQ(20, cache_->TEST_GetProbationUsage());
    EXPECT_EQ(97, cache_->GetUsage());
    // Over budget and cold at the head: x is the next victim.
    EXPECT_OK(Insert("y", /*charge*/ 4));
    EXPECT_FALSE(ContainsForTest("x"));
    for (int i = 1; i < 8; i++) {
      EXPECT_TRUE(ContainsForTest("r" + std::to_string(i)));
    }
    EXPECT_EQ(81, cache_->GetUsage());
  }
}

// The promotion rule under mixed charges on a shard whose budget rounds to
// zero: every probation-bound insert is over budget, so eviction is
// probation-first and probation still sorts twice-hit from once-hit entries.
TEST_F(S3FifoCacheTest, ZeroBudgetMixedChargesKeepPromotion) {
  NewCache(/*capacity*/ 8);
  EXPECT_EQ(0, cache_->TEST_GetProbationBudget());
  EXPECT_OK(Insert("a", /*charge*/ 1));
  HitNTimes("a", 2);
  EXPECT_OK(Insert("b", /*charge*/ 3));
  HitNTimes("b", 1);
  EXPECT_OK(Insert("c", /*charge*/ 4));
  // Promotes a, evicts b.
  EXPECT_OK(Insert("d", /*charge*/ 2));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(InProbationForTest("a"));
  EXPECT_FALSE(ContainsForTest("b"));
  EXPECT_EQ(7, cache_->GetUsage());
  EXPECT_OK(Insert("e", /*charge*/ 1));
  // Needs 5: c and d go from probation, resident a is untouched.
  EXPECT_OK(Insert("f", /*charge*/ 5));
  EXPECT_TRUE(ContainsForTest("a"));
  EXPECT_FALSE(ContainsForTest("c"));
  EXPECT_FALSE(ContainsForTest("d"));
  EXPECT_TRUE(ContainsForTest("f"));
  EXPECT_EQ(7, cache_->GetUsage());
}

// Readmission under mixed charges: a probation victim much larger than the
// other entries (but within the shard) is remembered and readmitted, then
// survives a mixed-charge cold stream.
TEST_F(S3FifoCacheTest, GhostReadmitsLargeVictim) {
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("a", /*charge*/ 20));
  InsertN("c", 80);
  EXPECT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_OK(Insert("a", /*charge*/ 20));
  EXPECT_FALSE(InProbationForTest("a"));
  for (int i = 0; i < 200; i++) {
    EXPECT_OK(Insert("d" + std::to_string(i), (i % 2) ? 15 : 1));
    ASSERT_LE(cache_->GetUsage(), 100);
  }
  EXPECT_TRUE(ContainsForTest("a"));
}

// The ghost queue is bounded by charge (one shard's worth of victims)
// and by record count (the table size), whichever is tighter.
TEST_F(S3FifoCacheTest, GhostBoundedByChargeAndCount) {
  // Many small resident entries, large victims: the charge bound binds.
  // An occupancy-only bound (881 records) would keep all 49 victims here.
  NewCache(/*capacity*/ 1000);
  for (int i = 0; i < 880; i++) {
    std::string r = "r" + std::to_string(i);
    EXPECT_OK(Insert(r));
    HitNTimes(r, 2);
  }
  for (int i = 0; i < 50; i++) {
    EXPECT_OK(Insert("L" + std::to_string(i), /*charge*/ 100));
  }
  EXPECT_EQ(881, cache_->GetOccupancyCount());
  EXPECT_EQ(10, cache_->TEST_GetGhostSize());
  // L0 is 49 large victims back, far beyond one shard of charge: not
  // readmitted. L45 is within it: readmitted.
  EXPECT_OK(Insert("L0", /*charge*/ 100));
  EXPECT_TRUE(InProbationForTest("L0"));
  EXPECT_OK(Insert("L45", /*charge*/ 100));
  EXPECT_TRUE(ContainsForTest("L45"));
  EXPECT_FALSE(InProbationForTest("L45"));

  // One large resident entry, small victims: the count bound binds. A
  // charge-only bound would keep 100 records here.
  NewCache(/*capacity*/ 100);
  EXPECT_OK(Insert("big", /*charge*/ 80));
  HitNTimes("big", 2);
  InsertN("c", 1000);
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_EQ(21, cache_->GetOccupancyCount());
  EXPECT_EQ(21, cache_->TEST_GetGhostSize());
}

// A growth step that doubles the ghost ring costs 24 bytes per ring slot. With
// tiny entries, evicting for it would empty most of the shard: on every refill
// (non-strict, which then does not grow) or for good (strict, left holding
// fewer entries than before). The insert evicts one entry instead, as at the
// occupancy limit, and the table stays put at its load factor until there is
// room for the step.
TEST_F(S3FifoCacheTest, UnaffordableGhostDoublingDoesNotFlushShard) {
  // At each capacity the table stops at 1708 homes, where the next step would
  // double the ring from 1024 to 2048 slots (+24,576 bytes). At 120,000 bytes
  // the step can never fit; from 122,086 it fits once 16-byte entries are
  // evicted for it (all 1024 of them at 122,100).
  for (size_t capacity : {120000, 122100, 123500, 130000}) {
    for (bool strict : {false, true}) {
      S3FifoCacheOptions opts = TestS3FifoOptions(
          capacity, /*num_shard_bits*/ 0, strict, kFullChargeCacheMetadata);
      std::shared_ptr<Cache> cache = opts.MakeSharedCache();
      ASSERT_NE(nullptr, cache);
      size_t min_occupancy = std::numeric_limits<size_t>::max();
      for (int i = 0; i < 5000; ++i) {
        char key[17];
        snprintf(key, sizeof(key), "%016d", i);
        ASSERT_OK(cache->Insert(Slice(key, 16), nullptr, &kNoopCacheItemHelper,
                                /*charge*/ 16));
        if (i >= 2000) {
          min_occupancy = std::min(min_occupancy, cache->GetOccupancyCount());
        }
        ASSERT_LE(cache->GetUsage(), cache->GetCapacity());
      }
      EXPECT_GE(min_occupancy, 1000)
          << "capacity " << capacity << " strict " << strict;
    }
  }
}

// A victim with the largest charge a slot holds (UINT32_MAX; anything larger
// is standalone and never a victim) is remembered at that charge, so it
// still fits the charge bound next to another such victim and is readmitted
// to resident.
TEST_F(S3FifoCacheTest, GhostKeepsMaxSlotChargeVictim) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kMaxSlotCharge = std::numeric_limits<uint32_t>::max();
  // Raised by SetCapacity, which reserves nothing, so the test does not
  // map a large table (Windows commits the whole reservation).
  NewCache(/*capacity*/ 1 << 20);
  cache_->SetCapacity(2 * kMaxSlotCharge);
  EXPECT_OK(Insert("r"));
  HitNTimes("r", 2);
  EXPECT_OK(Insert("big", kMaxSlotCharge));
  // Promotes r and evicts big, remembering it.
  EXPECT_OK(Insert("filler", kMaxSlotCharge));
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_EQ(1, cache_->TEST_GetGhostSize());
  // Evicts filler, remembering it too: the two records stay within capacity,
  // so big is still remembered.
  EXPECT_OK(Insert("big", kMaxSlotCharge));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_FALSE(InProbationForTest("big"));
}

// A victim with the largest charge a slot holds (UINT32_MAX) counts in full
// toward the ghost's charge bound: two of them exceed a 6 GiB capacity, so
// the older is dropped and is not readmitted to resident.
TEST_F(S3FifoCacheTest, GhostChargeBoundCountsMaxSlotCharge) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kMaxSlotCharge = std::numeric_limits<uint32_t>::max();
  NewCache(/*capacity*/ 1 << 20);
  cache_->SetCapacity(6 * kGiB);
  // Small hot entries keep occupancy, the ghost's count bound, above its
  // record count, so only the charge bound drops records.
  for (int i = 0; i < 3; ++i) {
    const std::string key = "r" + std::to_string(i);
    EXPECT_OK(Insert(key));
    HitNTimes(key, 2);
  }
  EXPECT_OK(Insert("a", kMaxSlotCharge));
  // Evicts a, remembering it.
  EXPECT_OK(Insert("b", kMaxSlotCharge));
  EXPECT_FALSE(ContainsForTest("a"));
  EXPECT_EQ(1, cache_->TEST_GetGhostSize());
  // Evicts b. a and b together are over capacity, so a is dropped.
  EXPECT_OK(Insert("c", kMaxSlotCharge));
  EXPECT_EQ(1, cache_->TEST_GetGhostSize());
  EXPECT_OK(Insert("a", kMaxSlotCharge));
  EXPECT_TRUE(InProbationForTest("a"));
}

// Under a workload whose charges span 4 to 20000 (beyond three orders
// of magnitude; the largest exceeds the probation budget of 12000):
// usage never exceeds capacity after any operation, matches the sum of
// in-cache charges exactly, and every insert succeeds, including strict
// inserts with a handle, since nothing stays pinned.
TEST_F(S3FifoCacheTest, MixedChargeWorkloadRespectsCapacity) {
  const size_t kCapacity = 100000;
  const size_t kCharges[] = {4, 40, 400, 4000, 20000};
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed " + std::to_string(seed));
  for (bool strict : {false, true}) {
    NewCache(kCapacity, strict);
    Random rnd(seed);
    for (int op = 0; op < 20000; op++) {
      int k = static_cast<int>(rnd.Uniform(2000));
      std::string key = "k" + std::to_string(k);
      size_t charge = kCharges[k % 5];
      uint32_t action = rnd.Uniform(10);
      if (action < 7) {
        if (!LookupBool(key)) {
          S3FifoHandle* h = nullptr;
          ASSERT_OK(Insert(key, charge, strict ? &h : nullptr));
          if (strict) {
            ASSERT_NE(nullptr, h);
            EXPECT_FALSE(cache_->Release(h, true, false));
          }
        }
      } else if (action < 9) {
        ASSERT_OK(Insert(key, charge));
      } else {
        Erase(key);
      }
      ASSERT_LE(cache_->GetUsage(), kCapacity);
      if (op % 1000 == 0) {
        size_t sum = 0;
        size_t state = 0;
        while (state != SIZE_MAX) {
          cache_->ApplyToSomeEntries(
              [&](const Slice& /*k*/, Cache::ObjectPtr /*value*/, size_t c,
                  const Cache::CacheItemHelper* /*helper*/) { sum += c; },
              /*average_entries_per_lock*/ 1000, &state);
        }
        ASSERT_EQ(sum, cache_->GetUsage());
      }
    }
    EXPECT_EQ(0, cache_->GetPinnedUsage());
  }
}

// Pathological alternation of tiny (4) and huge (20000, over the budget of
// 12000) cold entries around one hot entry of each size: no loop, no
// capacity violation, and neither size class is starved. Both hot entries
// hit on every round after the first, and every cold entry of either size
// is admitted.
TEST_F(S3FifoCacheTest, AlternatingTinyAndHugeNoStarvation) {
  const size_t kCapacity = 100000;
  NewCache(kCapacity);
  int tiny_hits = 0;
  int huge_hits = 0;
  const int kRounds = 1000;
  for (int round = 0; round < kRounds; round++) {
    if (LookupBool("hot_tiny")) {
      tiny_hits++;
    } else {
      ASSERT_OK(Insert("hot_tiny", /*charge*/ 4));
    }
    ASSERT_LE(cache_->GetUsage(), kCapacity);
    if (LookupBool("hot_huge")) {
      huge_hits++;
    } else {
      ASSERT_OK(Insert("hot_huge", /*charge*/ 20000));
    }
    ASSERT_LE(cache_->GetUsage(), kCapacity);
    std::string tiny = "t" + std::to_string(round);
    ASSERT_OK(Insert(tiny, /*charge*/ 4));
    ASSERT_LE(cache_->GetUsage(), kCapacity);
    ASSERT_TRUE(ContainsForTest(tiny));
    std::string huge = "h" + std::to_string(round);
    ASSERT_OK(Insert(huge, /*charge*/ 20000));
    ASSERT_LE(cache_->GetUsage(), kCapacity);
    ASSERT_TRUE(ContainsForTest(huge));
  }
  EXPECT_EQ(kRounds - 1, tiny_hits);
  EXPECT_EQ(kRounds - 1, huge_hits);
}

#ifndef NDEBUG
// A slot-table reservation that fails at construction is reported by
// Cache::CreateFromString as InvalidArgument, with no cache, instead of
// aborting.
TEST_F(S3FifoCacheTest, CreateFromStringReportsReservationFailure) {
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::S3FifoCacheShard:Reserved",
      [](void* arg) { *static_cast<S3FifoHandle**>(arg) = nullptr; });
  SyncPoint::GetInstance()->EnableProcessing();
  ConfigOptions config_options;
  std::shared_ptr<Cache> cache;
  const Status s = Cache::CreateFromString(
      config_options, "s3fifo_cache://capacity=1M;num_shard_bits=2", &cache);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
  EXPECT_EQ(nullptr, cache);
}
#endif  // NDEBUG

// Every exposed scalar option survives serialize -> parse, both into
// S3FifoCacheOptions and through Cache::CreateFromString into the cache.
TEST_F(S3FifoCacheTest, CreateFromStringRoundTripsScalarOptions) {
  ConfigOptions config_options;
  S3FifoCacheOptions a = TestS3FifoOptions(
      /*capacity*/ 12345, /*num_shard_bits*/ 3,
      /*strict_capacity_limit*/ true, kDontChargeCacheMetadata);
  a.use_adaptive_mutex = !kDefaultToAdaptiveMutex;
  a.charge_ghost_metadata = false;
  S3FifoCacheOptions b = TestS3FifoOptions(
      /*capacity*/ size_t{1} << 30, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kFullChargeCacheMetadata);
  for (const S3FifoCacheOptions& opts : {a, b}) {
    std::string str;
    ASSERT_OK(OptionTypeInfo::SerializeType(
        config_options, S3FifoCacheOptionsTypeInfo(), &opts, &str));
    EXPECT_EQ(std::string::npos, str.find("memory_allocator"));
    EXPECT_EQ(std::string::npos, str.find("secondary_cache"));

    S3FifoCacheOptions parsed;
    ASSERT_OK(OptionTypeInfo::ParseStruct(config_options, "s3fifo_cache",
                                          &S3FifoCacheOptionsTypeInfo(),
                                          "s3fifo_cache", str, &parsed));
    EXPECT_EQ(opts.capacity, parsed.capacity);
    EXPECT_EQ(opts.num_shard_bits, parsed.num_shard_bits);
    EXPECT_EQ(opts.strict_capacity_limit, parsed.strict_capacity_limit);
    EXPECT_EQ(opts.metadata_charge_policy, parsed.metadata_charge_policy);
    EXPECT_EQ(opts.use_adaptive_mutex, parsed.use_adaptive_mutex);
    EXPECT_EQ(opts.charge_ghost_metadata, parsed.charge_ghost_metadata);

    std::shared_ptr<Cache> cache;
    ASSERT_OK(Cache::CreateFromString(config_options, "s3fifo_cache://" + str,
                                      &cache));
    auto* fifo = dynamic_cast<S3FifoCache*>(cache.get());
    ASSERT_NE(nullptr, fifo);
    EXPECT_EQ(opts.capacity, fifo->GetCapacity());
    EXPECT_EQ(opts.num_shard_bits, fifo->GetNumShardBits());
    EXPECT_EQ(opts.strict_capacity_limit, fifo->HasStrictCapacityLimit());
    ASSERT_OK(cache->Insert("k", nullptr, &kNoopCacheItemHelper, 1));
    EXPECT_EQ(opts.metadata_charge_policy == kDontChargeCacheMetadata,
              cache->GetUsage() == 1);
  }
}

// charge_ghost_metadata in a s3fifo_cache:// string reaches the shards: an
// empty one-shard cache under the default kFullChargeCacheMetadata charges its
// initial table, plus its initial ghost only when the option is on.
TEST_F(S3FifoCacheTest, CreateFromStringPassesChargeGhostMetadata) {
  ConfigOptions config_options;
  for (bool charge_ghost : {false, true}) {
    SCOPED_TRACE(charge_ghost ? "ghost charged" : "ghost not charged");
    std::shared_ptr<Cache> cache;
    ASSERT_OK(Cache::CreateFromString(
        config_options,
        std::string("s3fifo_cache://capacity=1M;num_shard_bits=0;"
                    "charge_ghost_metadata=") +
            (charge_ghost ? "true" : "false"),
        &cache));
    ASSERT_NE(nullptr, dynamic_cast<S3FifoCache*>(cache.get()));
    EXPECT_EQ(charge_ghost ? S3FifoCacheShard::MetaChargeFor(4)
                           : S3FifoCacheShard::TableChargeFor(4),
              cache->GetUsage());
  }
}

// Spaces inside the braces are trimmed as in the LRU form, so a s3fifo_cache://
// value written that way builds a S3FifoCache instead of falling through to the
// object registry, which returns OK and leaves the caller's cache unchanged.
TEST_F(S3FifoCacheTest, CreateFromStringTrimsSpacesInsideBraces) {
  ConfigOptions config_options;
  for (const char* value :
       {"{ s3fifo_cache://capacity=1M}", "{s3fifo_cache://capacity=1M }",
        "{  s3fifo_cache://capacity=1M; num_shard_bits=2 }",
        " s3fifo_cache://capacity=1M", " {s3fifo_cache://capacity=1M} ",
        "{{s3fifo_cache://capacity=1M}}",
        " { {s3fifo_cache://capacity=1M} } "}) {
    std::shared_ptr<Cache> cache;
    ASSERT_OK(Cache::CreateFromString(config_options, value, &cache)) << value;
    ASSERT_NE(nullptr, cache) << value;
    EXPECT_STREQ("S3FifoCache", cache->Name()) << value;
    EXPECT_EQ(size_t{1} << 20, cache->GetCapacity()) << value;
  }
}

// Invalid configuration fails with InvalidArgument naming the field, and
// leaves the output untouched.
TEST_F(S3FifoCacheTest, CreateFromStringRejectsInvalidOptions) {
  ConfigOptions config_options;
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"s3fifo_cache://", "capacity"},
      {"s3fifo_cache://num_shard_bits=2", "capacity"},
      {"s3fifo_cache://capacity=0", "capacity"},
      // SIZE_MAX over the default 4096 shards: each share would wrap.
      {"s3fifo_cache://capacity=-1", "capacity"},
      {"s3fifo_cache://capacity=1M;num_shard_bits=20", "num_shard_bits"},
      {"s3fifo_cache://capacity=1M;num_shard_bits=25", "num_shard_bits"},
      {"s3fifo_cache://capacity=abc", "capacity"},
      {"s3fifo_cache://capacity=1M;num_shard_bits=x", "num_shard_bits"},
      {"s3fifo_cache://capacity=1M;strict_capacity_limit=maybe",
       "strict_capacity_limit"},
      {"s3fifo_cache://capacity=1M;metadata_charge_policy=kSometimes",
       "metadata_charge_policy"},
      // hash_seed is an expert option for diagnostics; the string does not
      // take it, so one value cannot reach many hosts through a shared
      // options string.
      {"s3fifo_cache://capacity=1M;hash_seed=42", "hash_seed"},
      {"s3fifo_cache://capacity=1M;use_adaptive_mutex=2", "use_adaptive_mutex"},
      {"s3fifo_cache://capacity=1M;charge_ghost_metadata=sometimes",
       "charge_ghost_metadata"},
      {"s3fifo_cache://capacity=1M;high_pri_pool_ratio=0.5",
       "high_pri_pool_ratio"},
      {"s3fifo_cache://capacity=1M;probation_ratio=0.2", "probation_ratio"},
      {"s3fifo_cache://capacity=1M;memory_allocator=jemalloc",
       "memory_allocator"},
      {"s3fifo_cache://capacity=1M;"
       "secondary_cache=compressed_secondary_cache://capacity=1M",
       "secondary_cache"},
  };
  for (const auto& [value, field] : cases) {
    std::shared_ptr<Cache> sentinel = NewLRUCache(1);
    std::shared_ptr<Cache> cache = sentinel;
    Status s = Cache::CreateFromString(config_options, value, &cache);
    EXPECT_TRUE(s.IsInvalidArgument()) << value << " -> " << s.ToString();
    EXPECT_NE(std::string::npos, s.ToString().find(field))
        << value << " -> " << s.ToString();
    EXPECT_EQ(sentinel, cache) << value;
  }
}

// kMaxLength caps each shard's reservation (at 2.7 MiB), so a string with a
// huge capacity builds capped tables: 16 shards at the cap reserve about
// 43 MiB, which every platform can afford.
TEST_F(S3FifoCacheTest, CreateFromStringBuildsCappedTables) {
  // TableCappedAt16BitSlotIndexes checks the exact size.
  const size_t kCappedShardBytes = S3FifoCacheShard::ReservationBytes(SIZE_MAX);
  EXPECT_LT(kCappedShardBytes, size_t{2800} << 10);
  // A 32-bit size_t: a 1 PiB capacity does not fit.
  if constexpr (sizeof(size_t) > 4) {
    ConfigOptions config_options;
    std::shared_ptr<Cache> cache;
    ASSERT_OK(Cache::CreateFromString(
        config_options,
        "s3fifo_cache://capacity=1125899906842624;num_shard_bits=4", &cache));
    ASSERT_NE(nullptr, cache);
    EXPECT_NE(std::string::npos, cache->GetPrintableOptions().find(
                                     "reserved_homes_per_shard: 65532\n"));
  }
}

// The s3fifo_cache:// path shards as MakeSharedCache does: num_shard_bits
// left at -1 follows S3FifoCache::DefaultShardBits, and an explicit one wins.
// Any negative value is automatic, as in ShardedCacheOptions, and 0 is the
// lowest explicit value; 32 MiB picks 3 automatic bits, so the two differ.
TEST_F(S3FifoCacheTest, CreateFromStringUsesDefaultShardBits) {
  // {string, expected bits}
  std::vector<std::pair<std::string, int>> cases = {
      {"s3fifo_cache://capacity=1M", 0},
      {"s3fifo_cache://capacity=32M", 3},
      {"s3fifo_cache://capacity=256M", 6},
      {"s3fifo_cache://capacity=32M;num_shard_bits=1", 1},
      {"s3fifo_cache://capacity=1M;num_shard_bits=5", 5},
      {"s3fifo_cache://capacity=32M;num_shard_bits=-1", 3},
      {"s3fifo_cache://capacity=32M;num_shard_bits=-2", 3},
      {"s3fifo_cache://capacity=32M;num_shard_bits=-100", 3},
      {"s3fifo_cache://capacity=32M;num_shard_bits=0", 0},
  };
  // 128 capped shards reserve ~341 MiB, committed up front on Windows.
#if !defined(OS_WIN)
  if (sizeof(size_t) == 8) {
    cases.emplace_back("s3fifo_cache://capacity=16G", 7);
  }
#endif  // !OS_WIN
  ConfigOptions config_options;
  for (const auto& [value, bits] : cases) {
    SCOPED_TRACE(value);
    std::shared_ptr<Cache> cache;
    ASSERT_OK(Cache::CreateFromString(config_options, value, &cache));
    ASSERT_NE(nullptr, cache);
    EXPECT_EQ(bits, static_cast<S3FifoCache*>(cache.get())->GetNumShardBits());
  }
}

// A block_cache= string builds the selected S3FifoCache, not a fallback,
// with the options it names. Its policy is covered by the shard tests.
TEST_F(S3FifoCacheTest, CreateFromStringBuildsSelectedCache) {
  for (const char* policy :
       {"kDontChargeCacheMetadata", "kFullChargeCacheMetadata"}) {
    SCOPED_TRACE(policy);
    BlockBasedTableOptions table_opts;
    ASSERT_OK(GetBlockBasedTableOptionsFromString(
        ConfigOptions(), BlockBasedTableOptions(),
        std::string("block_cache={s3fifo_cache://capacity=1M;num_shard_bits=2;"
                    "strict_capacity_limit=true;metadata_charge_policy=") +
            policy + "}",
        &table_opts));
    ASSERT_NE(nullptr, table_opts.block_cache);
    EXPECT_STREQ("S3FifoCache", table_opts.block_cache->Name());
    auto* fifo = dynamic_cast<S3FifoCache*>(table_opts.block_cache.get());
    ASSERT_NE(nullptr, fifo);
    EXPECT_EQ(size_t{1} << 20, fifo->GetCapacity());
    EXPECT_EQ(2, fifo->GetNumShardBits());
    EXPECT_TRUE(fifo->HasStrictCapacityLimit());
    // Only full metadata charging charges an empty cache for its tables.
    EXPECT_EQ(std::string(policy) == "kFullChargeCacheMetadata",
              fifo->GetUsage() > 0);
  }
}

// The advertised column-family forms build an S3FifoCache too: the nested
// block_based_table_factory={block_cache={...}} and blob_cache=, both through
// GetColumnFamilyOptionsFromString.
TEST_F(S3FifoCacheTest, ColumnFamilyOptionsStringsBuildS3FifoCache) {
  ColumnFamilyOptions cf_opts;
  ASSERT_OK(GetColumnFamilyOptionsFromString(
      ConfigOptions(), ColumnFamilyOptions(),
      "block_based_table_factory={block_cache={s3fifo_cache://capacity=1M;"
      "num_shard_bits=2}};blob_cache={s3fifo_cache://capacity=2M;"
      "num_shard_bits=1}",
      &cf_opts));
  ASSERT_NE(nullptr, cf_opts.table_factory);
  const auto* table_opts =
      cf_opts.table_factory->GetOptions<BlockBasedTableOptions>();
  ASSERT_NE(nullptr, table_opts);
  auto* block = dynamic_cast<S3FifoCache*>(table_opts->block_cache.get());
  ASSERT_NE(nullptr, block);
  EXPECT_EQ(size_t{1} << 20, block->GetCapacity());
  EXPECT_EQ(2, block->GetNumShardBits());
  auto* blob = dynamic_cast<S3FifoCache*>(cf_opts.blob_cache.get());
  ASSERT_NE(nullptr, blob);
  EXPECT_EQ(size_t{2} << 20, blob->GetCapacity());
  EXPECT_EQ(1, blob->GetNumShardBits());
}

// MakeSharedCache applies the string path's rules (ValidateS3FifoCacheOptions)
// and returns nullptr where Cache::CreateFromString returns InvalidArgument,
// except for capacity 0, which only the string treats as left out.
TEST_F(S3FifoCacheTest, MakeSharedCacheValidatesLikeCreateFromString) {
  S3FifoCacheOptions opts;
  opts.capacity = 1 << 20;
  for (int bits : {20, 25}) {
    opts.num_shard_bits = bits;
    Status s = ValidateS3FifoCacheOptions(opts);
    EXPECT_TRUE(s.IsInvalidArgument()) << bits << " -> " << s.ToString();
    EXPECT_EQ(nullptr, opts.MakeSharedCache()) << bits;
  }
  // Any negative value is automatic, as ShardedCacheOptions documents. 32 MiB
  // picks 3 automatic bits, so automatic and 0 differ.
  opts.capacity = size_t{32} << 20;
  ASSERT_EQ(3, S3FifoCache::DefaultShardBits(opts.capacity));
  for (int bits : {-1, -2, -100}) {
    opts.num_shard_bits = bits;
    EXPECT_OK(ValidateS3FifoCacheOptions(opts)) << bits;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache) << bits;
    EXPECT_EQ(S3FifoCache::DefaultShardBits(opts.capacity),
              static_cast<S3FifoCache*>(cache.get())->GetNumShardBits())
        << bits;
  }
  opts.num_shard_bits = -1;
  opts.capacity = SIZE_MAX;
  Status s = ValidateS3FifoCacheOptions(opts);
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
  EXPECT_EQ(nullptr, opts.MakeSharedCache());
  opts.capacity = 0;
  EXPECT_OK(ValidateS3FifoCacheOptions(opts));
  EXPECT_NE(nullptr, opts.MakeSharedCache());
}

// Strings that worked before never reach the s3fifo_cache:// branch: each
// builds the same LRUCache as the direct factory, and other URIs still go
// to the object registry.
TEST_F(S3FifoCacheTest, CreateFromStringLeavesExistingStringsUnchanged) {
  ConfigOptions config_options;
  LRUCacheOptions full(/*capacity*/ 1 << 20, /*num_shard_bits*/ 4,
                       /*strict_capacity_limit*/ true,
                       /*high_pri_pool_ratio*/ 0.25);
  full.low_pri_pool_ratio = 0.125;
  const std::string full_str =
      "capacity=1M;num_shard_bits=4;strict_capacity_limit=true;"
      "high_pri_pool_ratio=0.25;low_pri_pool_ratio=0.125";
  const std::vector<std::pair<std::string, std::shared_ptr<Cache>>> cases = {
      {"1M", NewLRUCache(1 << 20)},
      {"capacity=2M", NewLRUCache(2 << 20)},
      {full_str, full.MakeSharedCache()},
      {"{" + full_str + "}", full.MakeSharedCache()},
  };
  for (const auto& [value, expected] : cases) {
    std::shared_ptr<Cache> direct;
    ASSERT_OK(Cache::CreateFromString(config_options, value, &direct));
    BlockBasedTableOptions table_opts;
    ASSERT_OK(GetBlockBasedTableOptionsFromString(
        config_options, BlockBasedTableOptions(),
        "block_cache=" +
            (value.find(';') == std::string::npos || value[0] == '{'
                 ? value
                 : "{" + value + "}"),
        &table_opts));
    for (const std::shared_ptr<Cache>& actual :
         {direct, table_opts.block_cache}) {
      auto* lru = dynamic_cast<LRUCache*>(actual.get());
      auto* want = static_cast<LRUCache*>(expected.get());
      ASSERT_NE(nullptr, lru) << value;
      EXPECT_STREQ("LRUCache", lru->Name());
      EXPECT_EQ(want->GetCapacity(), lru->GetCapacity()) << value;
      EXPECT_EQ(want->GetNumShardBits(), lru->GetNumShardBits()) << value;
      EXPECT_EQ(want->HasStrictCapacityLimit(), lru->HasStrictCapacityLimit());
      EXPECT_EQ(want->GetHashSeed(), lru->GetHashSeed()) << value;
      EXPECT_EQ(want->GetHighPriPoolRatio(), lru->GetHighPriPoolRatio());
      EXPECT_EQ(want->GetShard(0).GetLowPriPoolRatio(),
                lru->GetShard(0).GetLowPriPoolRatio());
    }
  }

  for (const char* uri : {"foo://bar", "my_s3fifo_cache://capacity=1"}) {
    std::shared_ptr<Cache> sentinel = NewLRUCache(1);
    std::shared_ptr<Cache> cache = sentinel;
    Status s = Cache::CreateFromString(config_options, uri, &cache);
    EXPECT_FALSE(s.IsInvalidArgument()) << s.ToString();
    EXPECT_EQ(sentinel, cache);
  }
}

// Values that detect use after free and double free: the deleter marks the
// value dead before freeing it, and holders check that what they read is
// alive and belongs to the key they looked up. LiveValues() counts the
// values not yet deleted, so a leak or a double free leaves it nonzero.
namespace {
constexpr uint32_t kLiveMagic = 0x1a7e1a7e;
constexpr uint32_t kDeadMagic = 0xdeaddead;
std::atomic<int64_t>& LiveValues() {
  static std::atomic<int64_t> count{0};
  return count;
}
struct StressValue {
  explicit StressValue(uint32_t k) : magic(kLiveMagic), key(k) {
    LiveValues().fetch_add(1);
  }
  std::atomic<uint32_t> magic;
  const uint32_t key;
};
void DeleteStressValue(Cache::ObjectPtr obj, MemoryAllocator* /*alloc*/) {
  auto* value = static_cast<StressValue*>(obj);
  EXPECT_EQ(kLiveMagic, value->magic.exchange(kDeadMagic));
  LiveValues().fetch_sub(1);
  delete value;
}
const Cache::CacheItemHelper* StressHelper() {
  static const Cache::CacheItemHelper helper{CacheEntryRole::kMisc,
                                             &DeleteStressValue};
  return &helper;
}
// When set (before the stress threads start), StressKey pads keys to 16
// bytes, so they take the bijective-hash path every block cache key takes
// instead of a heap copy.
std::atomic<bool>& StressHashedKeys() {
  static std::atomic<bool> hashed{false};
  return hashed;
}
std::string StressKey(uint32_t k) {
  std::string key = "key" + std::to_string(k);
  if (StressHashedKeys().load(std::memory_order_relaxed)) {
    key.resize(S3FifoCacheShard::kInlineKeySize, '_');
  }
  return key;
}
void CheckStressValue(Cache* cache, Cache::Handle* h, uint32_t k) {
  auto* value = static_cast<StressValue*>(cache->Value(h));
  ASSERT_EQ(kLiveMagic, value->magic.load());
  ASSERT_EQ(k, value->key);
}
}  // namespace

// Populates both queues: resident holds a and b, probation c1..c7 and g.
void PopulateBothQueues(S3FifoCacheTest* t) {
  t->NewCache(/*capacity*/ 10);
  ASSERT_OK(t->Insert("a"));
  t->HitNTimes("a", 2);
  ASSERT_OK(t->Insert("b"));
  t->HitNTimes("b", 2);
  for (int i = 0; i < 8; i++) {
    ASSERT_OK(t->Insert("c" + std::to_string(i)));
  }
  ASSERT_OK(t->Insert("g"));
  ASSERT_FALSE(t->InProbationForTest("a"));
  ASSERT_TRUE(t->InProbationForTest("g"));
}

// Hits on both queues, Ref, non-erasing Release and a miss.
void HitLoop(S3FifoCacheTest* t, int rounds) {
  for (int i = 0; i < rounds; ++i) {
    for (const char* key : {"a", "g"}) {
      S3FifoHandle* h = t->Lookup(key);
      ASSERT_NE(nullptr, h);
      EXPECT_TRUE(t->cache_->Ref(h));
      EXPECT_FALSE(t->cache_->Release(h, true, false));
      EXPECT_FALSE(t->cache_->Release(h, true, false));
    }
    EXPECT_EQ(nullptr, t->Lookup("missing"));
  }
}

// Lookup (hit or miss), Ref and a Release that does not erase never take
// the shard lock: another thread completes them while this one holds it,
// including registering its reader slot.
TEST_F(S3FifoCacheTest, HitsNeverTakeShardLock) {
  PopulateBothQueues(this);
  bool completed = false;
  port::Thread hitter;
  {
    DMutexLock l(cache_->TEST_GetMutex());
    // A hit that takes the lock blocks until this scope ends.
    completed = FinishesBeforeTimeout([&] { HitLoop(this, 1000); }, &hitter);
  }
  hitter.join();
  EXPECT_TRUE(completed);
}

// Once the thread's reader slot exists, hits write no byte of the shard
// object: only the entries and the slot change.
TEST_F(S3FifoCacheTest, HitsWriteNoShardState) {
  PopulateBothQueues(this);
  HitLoop(this, 1);
  const std::string before(reinterpret_cast<const char*>(cache_),
                           sizeof(S3FifoCacheShard));
  HitLoop(this, 100);
  const std::string after(reinterpret_cast<const char*>(cache_),
                          sizeof(S3FifoCacheShard));
  EXPECT_TRUE(before == after);
}

// GetUsage, GetOccupancyCount and GetTableAddressCount take no lock: another
// thread completes them while this one holds the shard mutex. (Blob-cache
// charging calls GetUsage on every blob insert and lookup.)
TEST_F(S3FifoCacheTest, GettersTakeNoLock) {
  PopulateBothQueues(this);
  const size_t homes = cache_->GetTableAddressCount();
  size_t usage = 0;
  size_t occupancy = 0;
  size_t addresses = 0;
  bool completed = false;
  port::Thread getter;
  {
    DMutexLock l(cache_->TEST_GetMutex());
    // A getter that takes the lock cannot finish until this scope ends.
    completed = FinishesBeforeTimeout(
        [&] {
          usage = cache_->GetUsage();
          occupancy = cache_->GetOccupancyCount();
          addresses = cache_->GetTableAddressCount();
        },
        &getter);
  }
  getter.join();
  ASSERT_TRUE(completed);
  EXPECT_EQ(10, usage);
  EXPECT_EQ(10, occupancy);
  EXPECT_EQ(homes, addresses);
}

// After a multi-threaded run of lock-free and locked ref changes, pinned
// usage and unpinned probation charge match a walk of the queues, both while
// some handles are still held and after all are released.
TEST_F(S3FifoCacheTest, ConcurrentRefChangesKeepCountersExact) {
  NewCache(/*capacity*/ 300);
  constexpr int kThreads = 6;
  std::vector<std::vector<S3FifoHandle*>> held(kThreads);
  std::vector<port::Thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([this, t, &held] {
      Random rnd(1000 + t);
      std::vector<S3FifoHandle*>& mine = held[t];
      for (int i = 0; i < 20000; ++i) {
        const std::string key = "k" + std::to_string(rnd.Uniform(120));
        const uint32_t op = rnd.Uniform(10);
        if (op < 6) {
          S3FifoHandle* h = Lookup(key);
          if (h != nullptr) {
            mine.push_back(h);
          }
        } else if (op < 8) {
          S3FifoHandle* h = nullptr;
          EXPECT_OK(
              Insert(key, 1 + rnd.Uniform(4), rnd.OneIn(2) ? &h : nullptr));
          if (h != nullptr) {
            mine.push_back(h);
          }
        } else if (op == 8) {
          Erase(key);
        } else if (!mine.empty()) {
          const size_t idx = rnd.Uniform(static_cast<int>(mine.size()));
          cache_->Release(mine[idx], true, rnd.OneIn(8));
          mine[idx] = mine.back();
          mine.pop_back();
        }
        if (mine.size() > 6) {
          cache_->Release(mine.front(), true, false);
          mine.erase(mine.begin());
        }
      }
    });
  }
  for (port::Thread& thread : threads) {
    thread.join();
  }

  auto check = [&] {
    std::set<S3FifoHandle*> distinct;
    for (const auto& mine : held) {
      distinct.insert(mine.begin(), mine.end());
    }
    size_t pinned = 0;
    for (S3FifoHandle* h : distinct) {
      pinned += h->TotalCharge();
    }
    const ProbationWalk walk = WalkProbation();
    EXPECT_EQ(pinned, cache_->GetPinnedUsage());
    EXPECT_EQ(walk.charge, cache_->TEST_GetProbationUsage());
    EXPECT_EQ(walk.unpinned, cache_->TEST_GetProbationUnpinnedUsage());
  };
  check();
  // Released from a thread that did not take most of these refs.
  for (auto& mine : held) {
    for (S3FifoHandle* h : mine) {
      cache_->Release(h, true, false);
    }
    mine.clear();
  }
  check();
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

#ifndef NDEBUG
// Runs op on another thread, parks it at sync point `point`, runs
// `meanwhile` here, then lets op finish. Only op's first arrival parks:
// processing is off before `meanwhile` runs, so `meanwhile` may pass the
// same point.
void RunWhileParked(const std::string& point, const std::function<void()>& op,
                    const std::function<void()>& meanwhile) {
  std::promise<void> reached;
  std::promise<void> resume;
  std::shared_future<void> resumed = resume.get_future().share();
  SyncPoint::GetInstance()->SetCallBack(point, [&](void*) {
    reached.set_value();
    resumed.wait();
  });
  SyncPoint::GetInstance()->EnableProcessing();
  port::Thread t(op);
  // If op never reaches the point, skip meanwhile, let op finish and fail
  // after the join, instead of hanging or aborting on the joinable thread.
  const bool parked = reached.get_future().wait_for(kExpectedEventTimeout) ==
                      std::future_status::ready;
  SyncPoint::GetInstance()->DisableProcessing();
  if (parked) {
    meanwhile();
  }
  resume.set_value();
  t.join();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(parked) << point << " was not reached";
}

// As RunWhileParked, but parks op at its arrival number `arrival` (1-based)
// at `point`; earlier arrivals pass.
void RunWhileParkedAt(const std::string& point, int arrival,
                      const std::function<void()>& op,
                      const std::function<void()>& meanwhile) {
  std::promise<void> reached;
  std::promise<void> resume;
  std::shared_future<void> resumed = resume.get_future().share();
  int arrivals = 0;
  SyncPoint::GetInstance()->SetCallBack(point, [&](void*) {
    if (++arrivals == arrival) {
      reached.set_value();
      resumed.wait();
    }
  });
  SyncPoint::GetInstance()->EnableProcessing();
  port::Thread t(op);
  // As in RunWhileParked: fail after the join if op never parks.
  const bool parked = reached.get_future().wait_for(kExpectedEventTimeout) ==
                      std::future_status::ready;
  SyncPoint::GetInstance()->DisableProcessing();
  if (parked) {
    meanwhile();
  }
  resume.set_value();
  t.join();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(parked) << point << " arrival " << arrival << " was not reached";
}

// A Lookup parked on the first entry of a chain while the table grows many
// steps (each split relinks that chain) finishes in a bounded number of
// steps, and a hit is on its own key.
TEST_F(S3FifoCacheTest, LookupRacingSplitsTakesBoundedSteps) {
  NewCache(/*capacity*/ 1 << 20);
  // Keys whose hashes agree on the low 8 bits share home 0 until the table
  // has 256 homes, so they form one chain through every split below.
  std::vector<std::string> chain;
  for (int i = 0; chain.size() < 5; ++i) {
    const std::string key = "c" + std::to_string(i);
    if ((S3FifoCacheShard::ComputeHash(key, 0)[0] & 0xff) == 0) {
      chain.push_back(key);
    }
  }
  for (const std::string& key : chain) {
    ASSERT_OK(Insert(key));
  }
  // The oldest key is at the end of its chain (new entries link at the
  // head), so the Lookup walks the whole chain.
  const std::string target = chain.front();
  std::atomic<std::thread::id> lookup_thread{};
  std::atomic<int> steps{0};
  std::promise<void> reached;
  std::promise<void> resume;
  std::shared_future<void> resumed = resume.get_future().share();
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::Lookup:ChainStep", [&](void*) {
        if (std::this_thread::get_id() != lookup_thread.load()) {
          return;
        }
        if (steps.fetch_add(1) == 0) {
          reached.set_value();
          resumed.wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  S3FifoHandle* found = nullptr;
  port::Thread t([&] {
    lookup_thread.store(std::this_thread::get_id());
    found = Lookup(target);
  });
  ASSERT_EQ(std::future_status::ready,
            reached.get_future().wait_for(kExpectedEventTimeout));
  // EXPECT, not ASSERT: t must be resumed and joined before the test returns.
  for (int i = 0; i < 200; ++i) {
    EXPECT_OK(Insert("g" + std::to_string(i)));
  }
  EXPECT_GT(cache_->GetTableAddressCount(), 200);
  resume.set_value();
  t.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_LE(steps.load(), static_cast<int>(cache_->GetOccupancyCount()) + 1);
  if (found != nullptr) {
    UniqueId64x2 buf;
    EXPECT_EQ(target, cache_->KeyOf(found, &buf).ToString());
    cache_->Release(found, true, false);
  }
  EXPECT_TRUE(ContainsForTest(target));
}

// Reclamation: a Lookup parked after finding its entry keeps that slot
// from being reused across many reclaim passes, so once the entry is
// erased the Lookup misses instead of taking a ref on whatever reused the
// slot. A Lookup parked before reading its home across table growth may
// miss, but never crashes or loops.
TEST_F(S3FifoCacheTest, ReclaimWaitsForInFlightLookup) {
  NewCache(/*capacity*/ 1000);
  ASSERT_OK(Insert("k"));
  S3FifoHandle* found = nullptr;
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found", [&] { found = Lookup("k"); },
      [&] {
        Erase("k");
        // Enough locked operations to run reclaim, none of which grows the
        // table, then an entry with k's hash: it would land in k's slot
        // were that slot already free.
        for (int i = 0; i < 100; ++i) {
          Erase("missing" + std::to_string(i));
        }
        ASSERT_OK(cache_->Insert("k2", S3FifoCacheShard::ComputeHash("k", 0),
                                 nullptr, &kNoopCacheItemHelper, 1, nullptr,
                                 Cache::Priority::LOW));
      });
  EXPECT_EQ(nullptr, found);

  NewCache(/*capacity*/ 1000);
  ASSERT_OK(Insert("k"));
  RunWhileParked(
      "S3FifoCacheShard::Lookup:HomeLoaded",
      [&] {
        // Growth may have moved k to another chain, so a miss is allowed.
        found = Lookup("k");
        if (found != nullptr) {
          cache_->Release(found, true, false);
        }
      },
      [&] {
        const size_t homes = cache_->GetTableAddressCount();
        InsertN("x", 300);
        ASSERT_GT(cache_->GetTableAddressCount(), homes);
      });
  EXPECT_TRUE(LookupBool("k"));
}

// A Lookup stalled between its epoch announcement and its end keeps every
// slot retired meanwhile on its shard from being reused. A table whose free
// homes already exceed kRetiredSlotRoom does not grow for those slots: once
// the free slots run out, inserts are not cached until the Lookup ends, and
// the table keeps its size, during the stall and after it.
TEST_F(S3FifoCacheTest, StalledLookupDoesNotGrowTable) {
  constexpr size_t kCapacity = 4 << 20;
  constexpr size_t kCharge = 4096;
  NewCache(kCapacity);
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(Insert("w" + std::to_string(i), kCharge));
  }
  const size_t homes = cache_->GetTableAddressCount();
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found", [&] { LookupBool("w1999"); },
      [&] {
        for (int i = 0; i < 10000; ++i) {
          ASSERT_OK(Insert("s" + std::to_string(i), kCharge));
        }
        EXPECT_EQ(homes, cache_->GetTableAddressCount());
      });
  // The inserts that found no free slot are counted as reclaim waits, not as
  // a full table.
  const S3FifoCacheShard::Stats stats = cache_->GetStats();
  EXPECT_GT(stats.reclaim_wait_dropped, 0);
  EXPECT_EQ(0, stats.table_full_dropped);
  // Once the Lookup ended, its slots are reused and inserts are cached again,
  // with no growth.
  for (int i = 0; i < 50000; ++i) {
    ASSERT_OK(Insert("a" + std::to_string(i), kCharge));
  }
  EXPECT_EQ(homes, cache_->GetTableAddressCount());
  EXPECT_TRUE(ContainsForTest("a49999"));
  EXPECT_LE(cache_->GetUsage(), kCapacity);
}

// The same stall in a small full table (large entries): the table grows room
// for the slots retired meanwhile, at most kRetiredSlotRoom homes beyond its
// entries, and then inserts are not cached until the Lookup ends. The room
// stays; inserts after the stall reuse it without growing.
TEST_F(S3FifoCacheTest, StalledLookupGrowsSmallTableOnlyByRetiredSlotRoom) {
  constexpr size_t kCapacity = size_t{4} << 20;
  constexpr size_t kCharge = size_t{256} << 10;
  NewCache(kCapacity);
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Insert("w" + std::to_string(i), kCharge));
  }
  const size_t homes = cache_->GetTableAddressCount();
  size_t during = 0;
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found", [&] { LookupBool("w99"); },
      [&] {
        for (int i = 0; i < 2000; ++i) {
          ASSERT_OK(Insert("s" + std::to_string(i), kCharge));
        }
        during = cache_->GetTableAddressCount();
      });
  EXPECT_GT(during, homes);
  // The holders are the entries, the new entry and the slot of the entry its
  // insert evicted (retired only after the shard mutex is released).
  EXPECT_LE(during, cache_->GetOccupancyCount() +
                        S3FifoCacheShard::kRetiredSlotRoom + 2);
  EXPECT_GT(cache_->GetStats().reclaim_wait_dropped, 0);
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(Insert("a" + std::to_string(i), kCharge));
  }
  EXPECT_EQ(during, cache_->GetTableAddressCount());
  EXPECT_TRUE(ContainsForTest("a1999"));
  EXPECT_LE(cache_->GetUsage(), kCapacity);
}

// A GetPinnedUsage scan parked on its last slot, after it has read at least
// one pinned slot (as when its thread is preempted), does not keep this shard
// from reusing retired slots: each pinned slot is announced only while its
// charge is read. The inserts meanwhile are all cached, with no reclaim wait,
// and the table keeps its size; the scan still counts every pinned entry.
TEST_F(S3FifoCacheTest, ParkedPinnedUsageScanDoesNotHoldBackReclamation) {
  constexpr size_t kCapacity = 4 << 20;
  constexpr size_t kCharge = 4096;
  NewCache(kCapacity);
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(Insert("w" + std::to_string(i), kCharge));
  }
  std::vector<S3FifoHandle*> pinned;
  for (int i = 1990; i < 2000; ++i) {
    pinned.push_back(Lookup("w" + std::to_string(i)));
    ASSERT_NE(nullptr, pinned.back());
  }
  const size_t homes = cache_->GetTableAddressCount();
  // The first pinned slot is read before the park point: slot indexes start
  // at kFirstSlot = 1, so an index below homes is a position of at most
  // homes - 2, and the scan parks before position homes - 1.
  size_t first_pinned_index = std::numeric_limits<size_t>::max();
  for (S3FifoHandle* h : pinned) {
    first_pinned_index = std::min(first_pinned_index, cache_->TEST_IndexOf(h));
  }
  ASSERT_LT(first_pinned_index, homes);
  size_t scanned = 0;
  RunWhileParkedAt(
      "S3FifoCacheShard::GetPinnedUsage:Scan", static_cast<int>(homes),
      [&] { scanned = cache_->GetPinnedUsage(); },
      [&] {
        for (int i = 0; i < 10000; ++i) {
          ASSERT_OK(Insert("s" + std::to_string(i), kCharge));
        }
        EXPECT_EQ(homes, cache_->GetTableAddressCount());
      });
  const S3FifoCacheShard::Stats stats = cache_->GetStats();
  EXPECT_EQ(0, stats.reclaim_wait_dropped);
  EXPECT_EQ(0, stats.table_full_dropped);
  EXPECT_TRUE(ContainsForTest("s9999"));
  EXPECT_EQ(pinned.size() * kCharge, scanned);
  for (S3FifoHandle* h : pinned) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
}

// The same stall through S3FifoCache: S3FifoCache::GetStats sums the reclaim
// waits of its shards, and ReportProblems names them apart from a full table.
TEST_F(S3FifoCacheTest, CacheReportsReclaimWaits) {
  constexpr size_t kCharge = 4096;
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 4 << 20, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 2000; ++i) {
    ASSERT_OK(cache->Insert("w" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, kCharge));
  }
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found",
      [&] {
        Cache::Handle* h = cache->Lookup("w1999");
        if (h != nullptr) {
          cache->Release(h);
        }
      },
      [&] {
        for (int i = 0; i < 10000; ++i) {
          ASSERT_OK(cache->Insert("s" + std::to_string(i), nullptr,
                                  &kNoopCacheItemHelper, kCharge));
        }
      });
  const S3FifoCacheShard::Stats stats =
      static_cast<S3FifoCache*>(cache.get())->GetStats();
  EXPECT_GT(stats.reclaim_wait_dropped, 0);
  EXPECT_EQ(0, stats.table_full_dropped);
  // Reclaim waits come from thread scheduling under load, so they are
  // reported at INFO; only a full table or the helper registry warns.
  auto log = std::make_shared<S3FifoLogRecorder>();
  cache->ReportProblems(log);
  bool reported = false;
  for (const auto& [level, line] : log->Pop()) {
    EXPECT_NE(InfoLogLevel::WARN_LEVEL, level) << line;
    if (line.find("while slots retired for in-flight lookups waited") !=
        std::string::npos) {
      reported = true;
      EXPECT_EQ(InfoLogLevel::INFO_LEVEL, level);
    }
  }
  EXPECT_TRUE(reported);
}

// Attribution: a lock-free 0 <-> 1 ref change is credited to the queue in
// its own CAS snapshot, even when the lock holder moves the entry before
// the credit lands: a Release that unpins a probation entry promoted
// before it credits, and a Lookup that pins a probation entry erased
// before it credits.
TEST_F(S3FifoCacheTest, RefChangesCreditTheirSnapshotQueue) {
  auto expect_counters_match_walk = [&] {
    EXPECT_EQ(WalkProbation().unpinned,
              cache_->TEST_GetProbationUnpinnedUsage());
  };
  // Release vs promotion. Capacity 10, budget 1: p is hit twice and pinned;
  // c0..c8 fill the shard.
  NewCache(/*capacity*/ 10);
  ASSERT_OK(Insert("p"));
  HitNTimes("p", 2);
  S3FifoHandle* p = Lookup("p");
  ASSERT_NE(nullptr, p);
  InsertN("c", 9);
  RunWhileParked(
      "S3FifoCacheShard::Release:AfterUnref",
      [&] { EXPECT_FALSE(cache_->Release(p, true, false)); },
      [&] {
        // p is unpinned now, so this insert's probation pass promotes it.
        ASSERT_OK(Insert("x"));
        ASSERT_FALSE(InProbationForTest("p"));
        ASSERT_TRUE(ContainsForTest("p"));
      });
  expect_counters_match_walk();

  // Lookup vs Erase: q is in probation with unpinned company, and a
  // bystander probation entry b stays pinned throughout, so a credit landing
  // in the wrong queue shows as a mismatch instead of being clamped away as
  // "nothing pinned".
  NewCache(/*capacity*/ 10);
  ASSERT_OK(Insert("q"));
  ASSERT_OK(Insert("r"));
  ASSERT_OK(Insert("b"));
  S3FifoHandle* b = Lookup("b");
  ASSERT_NE(nullptr, b);
  S3FifoHandle* q = nullptr;
  RunWhileParked(
      "S3FifoCacheShard::Lookup:AfterRef", [&] { q = Lookup("q"); },
      [&] { Erase("q"); });
  ASSERT_NE(nullptr, q);
  expect_counters_match_walk();
  EXPECT_TRUE(cache_->Release(q, true, false));
  expect_counters_match_walk();
  EXPECT_EQ(1, cache_->GetPinnedUsage());
  EXPECT_FALSE(cache_->Release(b, true, false));
  expect_counters_match_walk();
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}
#endif  // !NDEBUG

// Many threads mix Lookup, Release (some erasing), Insert with and
// without a handle, overwrite, Erase and SetCapacity on a small cache whose
// tables grow during the run, while holding some pins for a long time.
// Every value a holder reads must be alive and its own; at the end every
// value is deleted exactly once.
TEST_F(S3FifoCacheTest, ConcurrentStressKeepsLifetimeExact) {
  // Heap keys, then 16-byte keys (the production path).
  for (bool hashed_keys : {false, true}) {
    SCOPED_TRACE(hashed_keys ? "16-byte keys" : "heap keys");
    StressHashedKeys().store(hashed_keys);
    {
      S3FifoCacheOptions opts = TestS3FifoOptions(
          /*capacity*/ 64 << 10, /*num_shard_bits*/ 1,
          /*strict_capacity_limit*/ false, kFullChargeCacheMetadata);
      std::shared_ptr<Cache> cache = opts.MakeSharedCache();
      ASSERT_NE(nullptr, cache);
      constexpr int kThreads = 8;
      std::vector<port::Thread> threads;
      threads.reserve(kThreads);
      for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&cache, t] {
          Random rnd(7 + t);
          std::vector<std::pair<Cache::Handle*, uint32_t>> held;
          std::vector<std::pair<Cache::Handle*, uint32_t>> long_held;
          for (int i = 0; i < 20000; ++i) {
            const uint32_t k = rnd.Skewed(11);
            const std::string key = StressKey(k);
            switch (rnd.Uniform(12)) {
              case 0:
              case 1:
              case 2: {
                Cache::Handle* h = nullptr;
                ASSERT_OK(cache->Insert(key, new StressValue(k), StressHelper(),
                                        64 + rnd.Uniform(2048),
                                        rnd.OneIn(2) ? &h : nullptr));
                if (h != nullptr) {
                  held.emplace_back(h, k);
                }
                break;
              }
              case 3:
                cache->Erase(key);
                break;
              case 4:
                if (rnd.OneIn(100)) {
                  cache->SetCapacity(rnd.OneIn(2) ? (16 << 10) : (64 << 10));
                }
                break;
              default: {
                Cache::Handle* h = cache->Lookup(key);
                if (h == nullptr) {
                  break;
                }
                CheckStressValue(cache.get(), h, k);
                if (rnd.OneIn(50) && long_held.size() < 4) {
                  long_held.emplace_back(h, k);
                } else {
                  held.emplace_back(h, k);
                }
                break;
              }
            }
            if (held.size() > 4 || (!held.empty() && rnd.OneIn(2))) {
              const size_t idx = rnd.Uniform(static_cast<int>(held.size()));
              CheckStressValue(cache.get(), held[idx].first, held[idx].second);
              cache->Release(held[idx].first,
                             /*erase_if_last_ref*/ rnd.OneIn(10));
              held[idx] = held.back();
              held.pop_back();
            }
            if (!long_held.empty() && rnd.OneIn(2000)) {
              CheckStressValue(cache.get(), long_held.back().first,
                               long_held.back().second);
              cache->Release(long_held.back().first);
              long_held.pop_back();
            }
          }
          for (auto* list : {&held, &long_held}) {
            for (const auto& [h, k] : *list) {
              CheckStressValue(cache.get(), h, k);
              cache->Release(h);
            }
          }
        });
      }
      for (port::Thread& thread : threads) {
        thread.join();
      }
      EXPECT_EQ(0, cache->GetPinnedUsage());
      size_t charge_sum = 0;
      cache->ApplyToAllEntries(
          [&](const Slice& /*key*/, Cache::ObjectPtr value, size_t charge,
              const Cache::CacheItemHelper* /*helper*/) {
            EXPECT_EQ(kLiveMagic,
                      static_cast<StressValue*>(value)->magic.load());
            charge_sum += charge;
          },
          {});
      EXPECT_LE(charge_sum, cache->GetUsage());
    }
    EXPECT_EQ(0, LiveValues().load());
  }
  StressHashedKeys().store(false);
}

// Short-lived threads look up entries while a writer evicts and erases, so
// readers are created, exit and are adopted while slots are retired and
// reclaimed. Every value a reader sees must be alive and its own, and every
// value is deleted exactly once. Meant for ASan.
TEST_F(S3FifoCacheTest, ThreadChurnLookupsKeepLifetimeExact) {
  {
    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 32 << 10, /*num_shard_bits*/ 1,
        /*strict_capacity_limit*/ false, kDefaultCacheMetadataChargePolicy);
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    constexpr uint32_t kKeys = 2000;
    std::atomic<bool> stop{false};
    port::Thread writer([&] {
      Random rnd(11);
      for (int i = 0; !stop.load(std::memory_order_relaxed); ++i) {
        const uint32_t k = rnd.Uniform(kKeys);
        ASSERT_OK(cache->Insert(StressKey(k), new StressValue(k),
                                StressHelper(), /*charge*/ 64));
        if (i % 7 == 0) {
          cache->Erase(StressKey(rnd.Uniform(kKeys)));
        }
      }
    });
    for (int wave = 0; wave < 200; ++wave) {
      std::vector<port::Thread> readers;
      readers.reserve(4);
      for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&cache, wave, t] {
          Random rnd(static_cast<uint32_t>(wave * 4 + t));
          for (int i = 0; i < 200; ++i) {
            const uint32_t k = rnd.Uniform(kKeys);
            Cache::Handle* h = cache->Lookup(StressKey(k));
            if (h != nullptr) {
              CheckStressValue(cache.get(), h, k);
              cache->Release(h);
            }
          }
        });
      }
      for (port::Thread& r : readers) {
        r.join();
      }
    }
    stop.store(true);
    writer.join();
  }
  EXPECT_EQ(0, LiveValues().load());
}

// A thread whose Lookup on shard A is followed by a Lookup on shard B must
// stay visible to A's reader scan until its first Lookup's reads are done,
// or A frees slots and heap keys that Lookup still reads. ThreadReader::shard
// is stored with release and loaded with acquire for this. x86 keeps stores
// in order, so only a weakly ordered CPU (aarch64) can fail this test; run it
// there under ASan with --gtest_repeat. Not observed to fail with the
// orderings relaxed: a smoke test, not a reproducer.
TEST_F(S3FifoCacheTest, CrossShardLookupPingPong) {
  {
    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 32 << 10, /*num_shard_bits*/ 1,
        /*strict_capacity_limit*/ false, kDefaultCacheMetadataChargePolicy);
    opts.hash_seed = 0;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    // Heap-stored keys (not 16 bytes long) of each shard.
    std::vector<uint32_t> keys[2];
    for (uint32_t k = 0; keys[0].size() < 64 || keys[1].size() < 64; ++k) {
      const auto hash = S3FifoCacheShard::ComputeHash(StressKey(k), 0);
      std::vector<uint32_t>& shard_keys =
          keys[S3FifoCacheShard::HashPieceForSharding(hash) & 1];
      if (shard_keys.size() < 64) {
        shard_keys.push_back(k);
      }
    }
    std::atomic<bool> stop{false};
    // Writers churn both shards, so slots and heap keys are retired and
    // reclaimed while the readers run.
    std::vector<port::Thread> writers;
    writers.reserve(2);
    for (int w = 0; w < 2; ++w) {
      writers.emplace_back([&, w] {
        Random rnd(101 + w);
        while (!stop.load(std::memory_order_relaxed)) {
          const uint32_t k = keys[rnd.Uniform(2)][rnd.Uniform(64)];
          if (rnd.OneIn(4)) {
            cache->Erase(StressKey(k));
          } else {
            ASSERT_OK(cache->Insert(StressKey(k), new StressValue(k),
                                    StressHelper(), 512 + rnd.Uniform(512)));
          }
        }
      });
    }
    // Readers alternate between the two shards on every Lookup.
    std::vector<port::Thread> readers;
    readers.reserve(4);
    for (int r = 0; r < 4; ++r) {
      readers.emplace_back([&, r] {
        Random rnd(201 + r);
        for (int i = 0; i < 100000; ++i) {
          const uint32_t k = keys[i & 1][rnd.Uniform(64)];
          Cache::Handle* h = cache->Lookup(StressKey(k));
          if (h != nullptr) {
            CheckStressValue(cache.get(), h, k);
            cache->Release(h);
          }
        }
      });
    }
    for (port::Thread& t : readers) {
      t.join();
    }
    stop.store(true);
    for (port::Thread& t : writers) {
      t.join();
    }
  }
  EXPECT_EQ(0, LiveValues().load());
}

// Under strict_capacity_limit, concurrent inserts (with and without a
// handle), hits and releases never take usage above capacity, even while
// pins hold most of it.
TEST_F(S3FifoCacheTest, StrictCapacityHoldsUnderConcurrency) {
  static constexpr size_t kCapacity = 32 << 10;
  S3FifoCacheOptions opts = TestS3FifoOptions(kCapacity, /*num_shard_bits*/ 0,
                                              /*strict_capacity_limit*/ true,
                                              kFullChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  std::vector<port::Thread> threads;
  threads.reserve(6);
  for (int t = 0; t < 6; ++t) {
    threads.emplace_back([&cache, t] {
      Random rnd(50 + t);
      std::vector<Cache::Handle*> held;
      for (int i = 0; i < 20000; ++i) {
        const std::string key = "k" + std::to_string(rnd.Skewed(10));
        if (rnd.OneIn(3)) {
          Cache::Handle* h = nullptr;
          Status s = cache->Insert(key, nullptr, &kNoopCacheItemHelper,
                                   512 + rnd.Uniform(2048),
                                   rnd.OneIn(2) ? &h : nullptr);
          EXPECT_TRUE(s.ok() || s.IsMemoryLimit()) << s.ToString();
          if (h != nullptr) {
            held.push_back(h);
          }
        } else if (Cache::Handle* h = cache->Lookup(key)) {
          held.push_back(h);
        }
        // Up to six pins per thread hold more than the capacity in total,
        // so inserts keep running into the limit.
        if (held.size() > 6 || (!held.empty() && rnd.OneIn(4))) {
          cache->Release(held.front(), rnd.OneIn(10));
          held.erase(held.begin());
        }
        ASSERT_LE(cache->GetUsage(), kCapacity);
      }
      for (Cache::Handle* h : held) {
        cache->Release(h);
      }
    });
  }
  for (port::Thread& thread : threads) {
    thread.join();
  }
  EXPECT_LE(cache->GetUsage(), kCapacity);
  EXPECT_EQ(0, cache->GetPinnedUsage());
}

// Slot table: a 16-byte key is stored as a reversible hash, so it must come
// back exactly, under a nonzero seed, from ApplyToAllEntries and the
// eviction callback; other lengths come back from their heap copy.
TEST_F(S3FifoCacheTest, SlotTableReturnsExactKeys) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 1 << 20, /*num_shard_bits*/ 2,
      /*strict_capacity_limit*/ false, kDefaultCacheMetadataChargePolicy);
  opts.hash_seed = 12345;
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  std::set<std::string> inserted;
  for (int i = 0; i < 200; ++i) {
    char buf[17];
    snprintf(buf, sizeof(buf), "blockkey%08d", i);
    inserted.insert(std::string(buf, 16));
    inserted.insert("k" + std::to_string(i));
  }
  for (const std::string& key : inserted) {
    ASSERT_OK(cache->Insert(key, nullptr, &kNoopCacheItemHelper, 1));
  }
  std::set<std::string> listed;
  cache->ApplyToAllEntries(
      [&](const Slice& key, Cache::ObjectPtr /*value*/, size_t /*charge*/,
          const Cache::CacheItemHelper* /*helper*/) {
        listed.insert(key.ToString());
      },
      {});
  EXPECT_EQ(inserted, listed);
  for (const std::string& key : inserted) {
    Cache::Handle* h = cache->Lookup(key);
    ASSERT_NE(nullptr, h);
    cache->Release(h);
  }

  std::set<std::string> evicted;
  cache->SetEvictionCallback(
      [&](const Slice& key, Cache::Handle* /*h*/, bool /*was_hit*/) {
        evicted.insert(key.ToString());
        return false;
      });
  cache->SetCapacity(0);
  EXPECT_EQ(inserted, evicted);
}

// Slot table: linear-hashing growth relinks chains as the table grows past
// its initial size, and every key stays findable through growth and
// erasure.
TEST_F(S3FifoCacheTest, SlotTableGrowthKeepsEveryKeyFindable) {
  NewCache(/*capacity*/ 1 << 20);
  const size_t initial_homes = cache_->GetTableAddressCount();
  auto key = [](int i) {
    if (i % 2 == 0) {
      char buf[17];
      snprintf(buf, sizeof(buf), "slotkey%09d", i);
      return std::string(buf, 16);
    }
    return "s" + std::to_string(i);
  };
  constexpr int kKeys = 5000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Insert(key(i)));
  }
  EXPECT_GT(cache_->GetTableAddressCount(), initial_homes);
  EXPECT_EQ(kKeys, cache_->GetOccupancyCount());
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_TRUE(LookupBool(key(i))) << key(i);
  }
  for (int i = 0; i < kKeys; i += 3) {
    Erase(key(i));
  }
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_EQ(i % 3 != 0, LookupBool(key(i))) << key(i);
  }
}

// Slot table: the table never holds more slots than it reserved. Unpinned
// entries are taken by occupancy eviction before it fills; once every slot
// holds a pinned entry, an insert with a handle gets an entry outside the
// table, under strict_capacity_limit too since it fits.
TEST_F(S3FifoCacheTest, FullSlotTableEvictsOrGoesStandalone) {
  // capacity / 64 is the 2048-home floor of the table, so the table tops
  // out at 2048 homes while charge never runs out.
  constexpr int kHomes = 2048;
  NewCache(/*capacity*/ kHomes * 64);
  for (int i = 0; i < 3 * kHomes; ++i) {
    ASSERT_OK(Insert("u" + std::to_string(i)));
  }
  EXPECT_EQ(kHomes, cache_->GetTableAddressCount());
  EXPECT_LE(cache_->GetOccupancyCount(), kHomes * 3 / 5 + 1);
  EXPECT_GT(cache_->GetOccupancyCount(), 0);
  cache_->EraseUnRefEntries();

  std::vector<S3FifoHandle*> pins;
  for (int i = 0; i < kHomes; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pins.push_back(h);
  }
  EXPECT_EQ(kHomes, cache_->GetOccupancyCount());
  S3FifoHandle* outside = nullptr;
  ASSERT_OK(Insert("outside", /*charge*/ 1, &outside));
  ASSERT_NE(nullptr, outside);
  EXPECT_EQ(kHomes, cache_->GetOccupancyCount());
  EXPECT_FALSE(LookupBool("outside"));
  EXPECT_EQ(kHomes + 1, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Release(outside, true, false));

  cache_->SetStrictCapacityLimit(true);
  S3FifoHandle* strict = nullptr;
  ASSERT_OK(Insert("strict", /*charge*/ 1, &strict));
  ASSERT_NE(nullptr, strict);
  EXPECT_TRUE(strict->IsStandalone());
  EXPECT_EQ(kHomes, cache_->GetOccupancyCount());
  EXPECT_FALSE(LookupBool("strict"));
  EXPECT_EQ(kHomes + 1, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Release(strict, true, false));
  for (S3FifoHandle* h : pins) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

namespace {
struct CountedValue {
  int deletes = 0;
};
void DeleteCounted(Cache::ObjectPtr obj, MemoryAllocator* /*alloc*/) {
  ++static_cast<CountedValue*>(obj)->deletes;
}
const Cache::CacheItemHelper* CountedHelper() {
  static const Cache::CacheItemHelper helper{CacheEntryRole::kMisc,
                                             &DeleteCounted};
  return &helper;
}

Status InsertCounted(S3FifoCacheShard* shard, const std::string& key,
                     CountedValue* value, S3FifoHandle** handle) {
  return shard->Insert(key, S3FifoCacheShard::ComputeHash(key, 0), value,
                       CountedHelper(), /*charge*/ 1, handle,
                       Cache::Priority::LOW);
}

std::string ProbationHeadKey(S3FifoCacheTest* t) {
  S3FifoHandle* fifo;
  t->cache_->TEST_GetProbationList(&fifo);
  return t->cache_->TEST_Next(fifo)->key().ToString();
}
}  // namespace

// Overwriting a key at max table length: the occupancy eviction, which the
// overwrite does not need, must not evict the entry being replaced, here
// the probation head and then the resident hand (the next victim of each
// queue). The overwrite replaces it like any other: the new value is
// visible, occupancy is unchanged, the old value is deleted exactly once.
// For the resident hand every probation entry is pinned during the
// overwrite, so an occupancy eviction there could take only the hand.
TEST_F(S3FifoCacheTest, OverwriteAtMaxLengthKeepsReplacedEntry) {
  for (bool resident_victim : {false, true}) {
    SCOPED_TRACE("resident_victim=" + std::to_string(resident_victim));
    // 2048 homes, the table's floor; charge never runs out.
    NewCache(/*capacity*/ 2048 * 64);
    InsertN("u", 3000);
    ASSERT_EQ(2048, cache_->GetTableAddressCount());
    CountedValue old_value;
    CountedValue new_value;
    ASSERT_OK(InsertCounted(cache_, "victim", &old_value, nullptr));
    int filler = 0;
    std::vector<S3FifoHandle*> pins;
    if (resident_victim) {
      HitNTimes("victim", 2);
      // Resident is empty, so the probation pass that reaches victim
      // promotes it; it is then resident's only entry, the hand.
      while (InProbationForTest("victim")) {
        ASSERT_OK(Insert("f" + std::to_string(filler++)));
      }
      // Every probation entry pinned: an occupancy eviction finds nothing
      // to evict there and goes on to victim.
      std::vector<std::string> keys;
      S3FifoHandle* fifo;
      cache_->TEST_GetProbationList(&fifo);
      for (S3FifoHandle* e = cache_->TEST_Next(fifo); e != fifo;
           e = cache_->TEST_Next(e)) {
        keys.push_back(e->key().ToString());
      }
      for (const std::string& key : keys) {
        S3FifoHandle* pin = Lookup(key);
        ASSERT_NE(nullptr, pin) << key;
        pins.push_back(pin);
      }
    } else {
      while (ProbationHeadKey(this) != "victim") {
        ASSERT_OK(Insert("f" + std::to_string(filler++)));
      }
    }
    // The next new entry would run occupancy eviction.
    const size_t occupancy = cache_->GetOccupancyCount();
    ASSERT_GT((occupancy + 1) * 5, size_t{2048} * 3);

    Status st = InsertCounted(cache_, "victim", &new_value, nullptr);
    EXPECT_TRUE(st.IsOkOverwritten()) << st.ToString();
    EXPECT_EQ(occupancy, cache_->GetOccupancyCount());
    EXPECT_EQ(1, old_value.deletes);
    EXPECT_EQ(0, new_value.deletes);
    for (S3FifoHandle* pin : pins) {
      EXPECT_FALSE(cache_->Release(pin, true, false));
    }
    S3FifoHandle* h = Lookup("victim");
    ASSERT_NE(nullptr, h);
    EXPECT_EQ(&new_value, h->value());
    EXPECT_FALSE(cache_->Release(h, true, false));
    DeleteCache();
    EXPECT_EQ(1, old_value.deletes);
    EXPECT_EQ(1, new_value.deletes);
  }
}

// An overwrite that finds no free slot is still accepted (with a handle, as
// an entry outside the table; without one, dropped), strict or not when it
// fits, so the old value must not stay visible.
TEST_F(S3FifoCacheTest, OverwriteWithoutFreeSlotHidesOldValue) {
  constexpr int kHomes = 2048;
  for (int mode = 0; mode < 4; ++mode) {
    const bool with_handle = (mode & 1) != 0;
    const bool strict = (mode & 2) != 0;
    SCOPED_TRACE("with_handle=" + std::to_string(with_handle) +
                 " strict=" + std::to_string(strict));
    NewCache(/*capacity*/ kHomes * 64, strict);
    std::vector<S3FifoHandle*> pins;
    for (int i = 0; i < kHomes - 1; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
      pins.push_back(h);
    }
    CountedValue old_value;
    CountedValue new_value;
    S3FifoHandle* old_handle = nullptr;
    ASSERT_OK(InsertCounted(cache_, "k", &old_value, &old_handle));
    ASSERT_EQ(kHomes, cache_->GetOccupancyCount());

    S3FifoHandle* outside = nullptr;
    Status st = InsertCounted(cache_, "k", &new_value,
                              with_handle ? &outside : nullptr);
    EXPECT_TRUE(st.IsOkOverwritten()) << st.ToString();
    EXPECT_EQ(nullptr, Lookup("k"));
    EXPECT_EQ(kHomes - 1, cache_->GetOccupancyCount());
    EXPECT_EQ(0, old_value.deletes);
    EXPECT_EQ(with_handle ? 0 : 1, new_value.deletes);
    if (with_handle) {
      ASSERT_NE(nullptr, outside);
      EXPECT_TRUE(outside->IsStandalone());
      EXPECT_EQ(&new_value, outside->value());
      EXPECT_TRUE(cache_->Release(outside, true, false));
      EXPECT_EQ(1, new_value.deletes);
    }
    EXPECT_TRUE(cache_->Release(old_handle, true, false));
    EXPECT_EQ(1, old_value.deletes);
    for (S3FifoHandle* p : pins) {
      EXPECT_FALSE(cache_->Release(p, true, false));
    }
    EXPECT_EQ(0, cache_->GetPinnedUsage());
  }
}

// Occupancy eviction is bounded by entries: at max table length, each
// insert of a zero-charge entry (as CacheWithSecondaryAdapter inserts)
// evicts exactly one entry, not every zero-charge entry it meets.
TEST_F(S3FifoCacheTest, OccupancyEvictionFreesOneEntryPerInsert) {
  NewCache(/*capacity*/ 2048 * 64);
  size_t evicted = 0;
  eviction_callback_ = [&](const Slice& /*key*/, Cache::Handle* /*h*/,
                           bool /*was_hit*/) {
    ++evicted;
    return false;
  };
  size_t most_per_insert = 0;
  for (int i = 0; i < 3000; ++i) {
    const size_t before = evicted;
    ASSERT_OK(Insert("z" + std::to_string(i), /*charge*/ 0));
    most_per_insert = std::max(most_per_insert, evicted - before);
  }
  EXPECT_EQ(2048, cache_->GetTableAddressCount());
  EXPECT_EQ(1, most_per_insert);
  EXPECT_EQ(3000, cache_->GetOccupancyCount() + evicted);
}

// At max table length every new insert also causes occupancy eviction, and
// overwrites of hot keys race lookups, erases, releases and GetPinnedUsage:
// every value a holder reads is alive and its own, and every value is
// deleted exactly once. Both shards are filled to max length on one thread
// first: under concurrent load, retired slots can wait for reclamation and
// stall growth (by design), so reaching max length during the concurrent
// phase would depend on scheduling.
TEST_F(S3FifoCacheTest, ConcurrentMaxLengthOverwritesKeepLifetimeExact) {
  {
    // 2048 homes per shard, and about one byte per entry: occupancy, not
    // charge, bounds the table.
    S3FifoCacheOptions opts = TestS3FifoOptions(
        /*capacity*/ 256 << 10, /*num_shard_bits*/ 1,
        /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    ASSERT_NE(nullptr, cache);
    auto* s3fifo = static_cast<S3FifoCache*>(cache.get());
    for (int i = 0; i < 100000 && cache->GetTableAddressCount() < 2 * 2048;
         ++i) {
      ASSERT_OK(cache->Insert("fill" + std::to_string(i), nullptr,
                              &kNoopCacheItemHelper, /*charge*/ 1));
    }
    // The table cannot shrink while it holds entries.
    ASSERT_EQ(2 * 2048, cache->GetTableAddressCount());
    const uint64_t occupancy_evictions_before =
        s3fifo->GetStats().occupancy_evictions;
    constexpr int kThreads = 8;
    std::atomic<bool> done{false};
    // GetPinnedUsage scans the slot table without the shard lock while
    // entries come and go.
    port::Thread poller([&] {
      while (!done.load()) {
        cache->GetPinnedUsage();
      }
    });
    std::vector<port::Thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&cache, t] {
        Random rnd(500 + t);
        std::vector<std::pair<Cache::Handle*, uint32_t>> held;
        for (int i = 0; i < 20000; ++i) {
          const uint32_t k = rnd.Skewed(13);
          const std::string key = StressKey(k);
          const uint32_t op = rnd.Uniform(100);
          if (op < 30) {
            Cache::Handle* h = nullptr;
            ASSERT_OK(cache->Insert(key, new StressValue(k), StressHelper(),
                                    1 + rnd.Uniform(2),
                                    rnd.OneIn(2) ? &h : nullptr));
            if (h != nullptr) {
              CheckStressValue(cache.get(), h, k);
              held.emplace_back(h, k);
            }
          } else if (op < 35) {
            cache->Erase(key);
          } else if (Cache::Handle* h = cache->Lookup(key)) {
            CheckStressValue(cache.get(), h, k);
            held.emplace_back(h, k);
          }
          if (held.size() > 8 || (!held.empty() && rnd.OneIn(2))) {
            const size_t idx = rnd.Uniform(static_cast<int>(held.size()));
            CheckStressValue(cache.get(), held[idx].first, held[idx].second);
            cache->Release(held[idx].first,
                           /*erase_if_last_ref*/ rnd.OneIn(10));
            held[idx] = held.back();
            held.pop_back();
          }
        }
        for (const auto& [h, k] : held) {
          CheckStressValue(cache.get(), h, k);
          cache->Release(h);
        }
      });
    }
    for (port::Thread& thread : threads) {
      thread.join();
    }
    done.store(true);
    poller.join();
    EXPECT_EQ(0, cache->GetPinnedUsage());
    // Both shards stayed at max length, so occupancy eviction ran during the
    // concurrent phase.
    EXPECT_EQ(2 * 2048, cache->GetTableAddressCount());
    EXPECT_GT(s3fifo->GetStats().occupancy_evictions,
              occupancy_evictions_before);
  }
  EXPECT_EQ(0, LiveValues().load());
}

// GetPinnedUsage takes no shard lock and is exact for every kind of pin:
// inserts with a handle and lock-free hits, in both queues and from two
// threads, an erased entry still pinned, and a standalone entry.
TEST_F(S3FifoCacheTest, GetPinnedUsageTakesNoShardLock) {
  NewCache(/*capacity*/ 1000);
  ASSERT_OK(Insert("r", /*charge*/ 2));
  HitNTimes("r", 2);
  for (int i = 0; i < 8; ++i) {
    ASSERT_OK(Insert("c" + std::to_string(i)));
  }
  cache_->SetCapacity(9);
  ASSERT_FALSE(InProbationForTest("r"));
  cache_->SetCapacity(1000);
  std::vector<S3FifoHandle*> held;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("p", /*charge*/ 3, &h));
  held.push_back(h);
  held.push_back(Lookup("r"));
  held.push_back(Lookup("c7"));
  port::Thread([&] {
    held.push_back(Lookup("r"));
    held.push_back(Lookup("c6"));
  }).join();
  ASSERT_OK(Insert("e", /*charge*/ 5));
  held.push_back(Lookup("e"));
  Erase("e");
  held.push_back(
      cache_->CreateStandalone("s", S3FifoCacheShard::ComputeHash("s", 0),
                               nullptr, &kNoopCacheItemHelper,
                               /*charge*/ 7, /*allow_uncharged*/ false));
  for (S3FifoHandle* x : held) {
    ASSERT_NE(nullptr, x);
  }
  // p + r (pinned twice, counted once) + c7 + c6 + e + s
  const size_t expected = 3 + 2 + 1 + 1 + 5 + 7;

  size_t seen = 0;
  bool completed = false;
  port::Thread reader;
  {
    DMutexLock l(cache_->TEST_GetMutex());
    completed = FinishesBeforeTimeout([&] { seen = cache_->GetPinnedUsage(); },
                                      &reader);
  }
  reader.join();
  EXPECT_TRUE(completed);
  EXPECT_EQ(expected, seen);
  for (S3FifoHandle* x : held) {
    cache_->Release(x, true, false);
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

#ifndef NDEBUG
// Counts the entries eviction visits (moves, checks, evicts) during op.
size_t CountEvictionVisits(const std::function<void()>& op) {
  std::atomic<size_t> visits{0};
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::EvictionVisit",
                                        [&](void*) { visits.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  op();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  return visits.load();
}

// In a shard whose entries are all pinned, or all but one percent, an
// insert visits a bounded number of entries once the first eviction has set
// the long pins aside, instead of rotating past every pinned entry of both
// queues each time.
TEST_F(S3FifoCacheTest, MostlyPinnedEvictionVisitsBounded) {
  // At most kPinnedRotationsPerCall (64) rotations per probation pass and per
  // idle resident pass (the resident count resets on each idle pass): one
  // probation pass and up to kMaxResidentIdlePasses (4) idle resident passes,
  // plus two aside checks and one evicted entry per insert.
  constexpr size_t kBound = 64 + 4 * 64 + 2 + 1;
  std::vector<S3FifoHandle*> pinned;
  auto release_all = [&] {
    for (S3FifoHandle* h : pinned) {
      cache_->Release(h, true, false);
    }
    pinned.clear();
  };

  // Fully pinned: 500 resident and 500 probation entries.
  NewCache(/*capacity*/ 1000);
  for (int i = 0; i < 500; ++i) {
    ASSERT_OK(Insert("r" + std::to_string(i)));
    HitNTimes("r" + std::to_string(i), 2);
  }
  InsertN("p", 500);
  // Promotes r0..r499, evicts p0.
  ASSERT_OK(Insert("x"));
  ASSERT_FALSE(InProbationForTest("r0"));
  for (const char* prefix : {"r", "p"}) {
    for (int i = 0; i < 500; ++i) {
      S3FifoHandle* h = Lookup(prefix + std::to_string(i));
      if (h != nullptr) {
        pinned.push_back(h);
      }
    }
  }
  pinned.push_back(Lookup("x"));
  ASSERT_EQ(1000, pinned.size());
  ASSERT_OK(Insert("first"));
  size_t most = 0;
  for (int i = 0; i < 100; ++i) {
    most = std::max(most, CountEvictionVisits([&] {
                      ASSERT_OK(Insert("y" + std::to_string(i)));
                    }));
  }
  EXPECT_LE(most, kBound);
  EXPECT_GT(most, 0);
  EXPECT_EQ(1000, cache_->GetPinnedUsage());
  release_all();

  // 99% pinned: each insert evicts one of the unpinned entries.
  NewCache(/*capacity*/ 1000);
  for (int i = 0; i < 990; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  InsertN("u", 10);
  ASSERT_OK(Insert("first"));
  most = 0;
  for (int i = 0; i < 100; ++i) {
    most = std::max(most, CountEvictionVisits([&] {
                      ASSERT_OK(Insert("y" + std::to_string(i)));
                    }));
    ASSERT_TRUE(ContainsForTest("y" + std::to_string(i)));
  }
  EXPECT_LE(most, kBound);
  EXPECT_GT(most, 0);
  EXPECT_EQ(1000, cache_->GetUsage());
  EXPECT_EQ(990, cache_->GetPinnedUsage());
  release_all();
}

// A resident pass that only meets pinned entries spends no hit, so a further
// pass would find the same entries: the resident call ends there instead of
// taking kMaxResidentIdlePasses passes. Here resident holds 40 pinned entries,
// too few to be set aside, and probation stays within its budget with the
// incoming entry, so resident pays first on every insert and probation evicts.
TEST_F(S3FifoCacheTest, PinnedOnlyResidentPassEndsCall) {
  constexpr int kResident = 40;
  NewCache(/*capacity*/ 440);
  for (int i = 0; i < kResident; ++i) {
    ASSERT_OK(Insert("r" + std::to_string(i), /*charge*/ 10));
    HitNTimes("r" + std::to_string(i), 2);
  }
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 10));
  }
  // Promotes r0..r39 and evicts p0.
  ASSERT_FALSE(InProbationForTest("r0"));
  ASSERT_FALSE(ContainsForTest("p0"));
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kResident; ++i) {
    pinned.push_back(Lookup("r" + std::to_string(i)));
    ASSERT_NE(nullptr, pinned.back());
  }
  ASSERT_EQ(440, cache_->GetUsage());
  ASSERT_LE(cache_->TEST_GetProbationUsage() + 10,
            cache_->TEST_GetProbationBudget());

  size_t most = 0;
  for (int i = 0; i < 20; ++i) {
    const std::string key = "y" + std::to_string(i);
    most = std::max(most, CountEvictionVisits(
                              [&] { ASSERT_OK(Insert(key, /*charge*/ 10)); }));
    ASSERT_TRUE(ContainsForTest(key));
  }
  // One pass over the pinned resident entries and the probation pass that
  // evicts (the aside list is empty). At least one visit, so the test fails if
  // the sync point stops firing.
  EXPECT_LT(most, 2 * kResident);
  EXPECT_GT(most, 0);
  EXPECT_EQ(0, cache_->TEST_GetAsideSize());
  EXPECT_EQ(440, cache_->GetUsage());
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}
#endif  // !NDEBUG

// Entries set aside stay in the table, charged to their queue, findable
// and erasable; once unpinned they return to their queue and are evicted
// in turn, or removed by EraseUnRefEntries.
TEST_F(S3FifoCacheTest, AsideEntriesReturnOnceUnpinned) {
  NewCache(/*capacity*/ 200);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 200; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p199 aside; x is dropped.
  ASSERT_OK(Insert("x"));
  EXPECT_FALSE(ContainsForTest("x"));
  ValidateProbationList([] {
    std::vector<std::string> keys;
    keys.reserve(64);
    for (int i = 0; i < 64; ++i) {
      keys.push_back("p" + std::to_string(i));
    }
    return keys;
  }());
  EXPECT_EQ(200, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(200, cache_->GetPinnedUsage());

  // Aside entries are found, and erased while pinned.
  EXPECT_TRUE(LookupBool("p150"));
  Erase("p160");
  EXPECT_FALSE(LookupBool("p160"));
  EXPECT_EQ(199, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(200, cache_->GetPinnedUsage());
  EXPECT_TRUE(cache_->Release(pinned[160], true, false));

  // An unpinned aside entry returns within a bounded number of evictions
  // and is evicted; the pinned ones stay.
  EXPECT_FALSE(cache_->Release(pinned[150], true, false));
  int inserts = 0;
  while (ContainsForTest("p150") && inserts < 200) {
    ASSERT_OK(Insert("y" + std::to_string(inserts++)));
  }
  EXPECT_FALSE(ContainsForTest("p150"));
  // 136 aside entries (p64..p199), kAsideChecksPerEviction (2) checked per
  // insert.
  EXPECT_LE(inserts, (200 - 64) / 2 + 1);
  // 198 pinned entries, the insert that evicted p150 and the one before it.
  EXPECT_EQ(200, cache_->GetOccupancyCount());

  // EraseUnRefEntries removes an unpinned aside entry at once.
  EXPECT_FALSE(cache_->Release(pinned[151], true, false));
  cache_->EraseUnRefEntries();
  EXPECT_FALSE(ContainsForTest("p151"));
  EXPECT_EQ(197, cache_->GetOccupancyCount());
  EXPECT_EQ(197, cache_->GetPinnedUsage());
  EXPECT_EQ(197, cache_->TEST_GetProbationUsage());
  for (int i = 0; i < 200; ++i) {
    if (i != 150 && i != 151 && i != 160) {
      EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    }
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_EQ(197, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(197, cache_->TEST_GetProbationUnpinnedUsage());
}

// Entries set aside while pinned stay within eviction's reach once
// released: an eviction that would fall short returns them to their queues,
// a chunk at a time, until its need is met, so a shrink or a large insert
// frees them like any other unpinned entry.
TEST_F(S3FifoCacheTest, ReleasedAsideEntriesAreEvictable) {
  auto pin_then_release = [&] {
    std::vector<S3FifoHandle*> pinned;
    for (int i = 0; i < 200; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
      pinned.push_back(h);
    }
    // Rotates p0..p63 and sets p64..p199 aside; x is dropped.
    ASSERT_OK(Insert("x"));
    ASSERT_EQ(136, cache_->TEST_GetAsideSize());
    for (S3FifoHandle* h : pinned) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
    ASSERT_EQ(0, cache_->GetPinnedUsage());
  };

  // A shrink reaches its target.
  NewCache(/*capacity*/ 200);
  pin_then_release();
  cache_->SetCapacity(100);
  EXPECT_EQ(100, cache_->GetUsage());

  // A strict insert with a handle that fits once unpinned entries are
  // evicted succeeds.
  NewCache(/*capacity*/ 200, /*strict*/ true);
  pin_then_release();
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("big", /*charge*/ 100, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_EQ(200, cache_->GetUsage());
  EXPECT_FALSE(cache_->Release(h, true, false));

  // So does one without a handle, instead of being dropped.
  NewCache(/*capacity*/ 200);
  pin_then_release();
  ASSERT_OK(Insert("big", /*charge*/ 100));
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_EQ(200, cache_->GetUsage());
}

#ifndef NDEBUG
// After a burst of pins is released, an eviction that falls short returns
// unpinned aside entries a chunk at a time and stops once its need is met,
// instead of walking the whole aside list under the mutex. The entries it
// did not reach stay within eviction's reach.
TEST_F(S3FifoCacheTest, AsideReturnIsBounded) {
  // Entries of charge kUnit in 2000 * kUnit: the table is large enough that
  // 2000 entries stay below the occupancy limit, so only charge decides what
  // is evicted.
  constexpr size_t kUnit = 512;
  NewCache(/*capacity*/ 2000 * kUnit);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 2000; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets the other 1936 aside; x is dropped.
  ASSERT_OK(Insert("x"));
  ASSERT_EQ(1936, cache_->TEST_GetAsideSize());
  for (S3FifoHandle* h : pinned) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  int visits = 0;
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::EvictionVisit",
                                        [&](void*) { ++visits; });
  SyncPoint::GetInstance()->EnableProcessing();
  // Needs 100: the queue holds 66 (p0..p63 and two returned), the rest
  // comes from the aside list.
  ASSERT_OK(Insert("big", /*charge*/ 100 * kUnit));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_TRUE(ContainsForTest("big"));
  EXPECT_EQ(2000 * kUnit, cache_->GetUsage());
  EXPECT_GT(visits, 0);
  EXPECT_LT(visits, 300);
  EXPECT_GT(cache_->TEST_GetAsideSize(), 1000);
  // The rest of the aside list is still evictable.
  cache_->SetCapacity(100 * kUnit);
  EXPECT_EQ(100 * kUnit, cache_->GetUsage());
}

// When nearly every entry stays pinned, the release of one aside entry flags
// the shard, and finding that entry would mean walking the whole aside list
// under the mutex. Without strict_capacity_limit each eviction call walks at
// most kAsideReturnChunksPerEviction chunks; the pinned entries it visits move
// behind the rest, so later inserts reach the unpinned entry, and once the
// walk has visited every entry, later inserts skip it. A shrink still walks
// the whole list and reaches its target. (Under strict_capacity_limit the walk
// is not bounded: StrictAsideWalkVisitsWholeList.)
TEST_F(S3FifoCacheTest, AsideWalkPerEvictionIsBounded) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  const std::string tail = "p" + std::to_string(kEntries - 1);
  std::vector<S3FifoHandle*> pinned;
  // Pins kEntries entries, sets all but p0..p63 aside, then releases only the
  // aside tail.
  auto pin_all_release_tail = [&](bool strict) {
    NewCache(/*capacity*/ kEntries * kUnit, strict);
    pinned.clear();
    for (int i = 0; i < kEntries; ++i) {
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
      pinned.push_back(h);
    }
    ASSERT_OK(Insert("x", /*charge*/ kUnit));
    ASSERT_FALSE(ContainsForTest("x"));
    ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
    EXPECT_FALSE(cache_->Release(pinned.back(), true, false));
    pinned.pop_back();
  };
  auto release_all = [&] {
    for (S3FifoHandle* h : pinned) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
    pinned.clear();
  };

  int visits = 0;
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::EvictionVisit",
                                        [&](void*) { ++visits; });
  SyncPoint::GetInstance()->EnableProcessing();
  {
    pin_all_release_tail(/*strict*/ false);
    // Each insert stays pinned, so no insert's need can be met from the
    // queue: each one walks aside entries until the tail is evicted.
    int inserts = 0;
    int max_visits = 0;
    int refused = 0;
    while (ContainsForTest(tail) && inserts < kEntries) {
      visits = 0;
      S3FifoHandle* h = nullptr;
      const Status s =
          Insert("y" + std::to_string(inserts++), /*charge*/ kUnit, &h);
      max_visits = std::max(max_visits, visits);
      if (h != nullptr) {
        pinned.push_back(h);
      }
      refused += s.ok() ? 0 : 1;
    }
    EXPECT_FALSE(ContainsForTest(tail));
    // A full walk visits every aside entry and passes over the 64 pinned
    // queue entries after every kAsideReturnChunk (64) of them.
    EXPECT_LT(max_visits, kAside / 2);
    EXPECT_GT(inserts, kAside / 256);
    EXPECT_LE(inserts, kAside / 64);
    EXPECT_EQ(0, refused);
    EXPECT_EQ((kEntries + inserts - 1) * kUnit, cache_->GetUsage());
    // Every insert but the last stopped a walk at the bound (an insert can
    // make more than one eviction call).
    EXPECT_GE(cache_->GetStats().aside_walks_cut_short, inserts - 1);
    // The walk has visited every aside entry: later inserts that fall short
    // check two aside entries and pass over the queue, without walking.
    int later_max_visits = 0;
    for (int i = 0; i < 20; ++i) {
      visits = 0;
      S3FifoHandle* h = nullptr;
      ASSERT_OK(Insert("z" + std::to_string(i), /*charge*/ kUnit, &h));
      later_max_visits = std::max(later_max_visits, visits);
      if (h != nullptr) {
        pinned.push_back(h);
      }
    }
    EXPECT_LT(later_max_visits, 200);
    release_all();
  }

  // A shrink frees the tail in one call.
  pin_all_release_tail(/*strict*/ false);
  cache_->SetCapacity((kEntries - 1) * kUnit);
  EXPECT_FALSE(ContainsForTest(tail));
  EXPECT_EQ((kEntries - 1) * kUnit, cache_->GetUsage());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  release_all();
}

// A release during a walk restarts it over the whole aside list, so an entry
// the walk already passed, released after it was passed, is still returned by
// the walk instead of waiting for the two aside checks each eviction makes.
TEST_F(S3FifoCacheTest, AsideWalkRestartsOnNewRelease) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  NewCache(/*capacity*/ kEntries * kUnit);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Sets p64..p1999 aside; x is dropped.
  ASSERT_OK(Insert("x", /*charge*/ kUnit));
  ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
  // Releasing the aside tail starts a walk; each insert below stays pinned,
  // so each one walks aside entries.
  EXPECT_FALSE(cache_->Release(pinned[kEntries - 1], true, false));
  pinned[kEntries - 1] = nullptr;
  std::vector<S3FifoHandle*> held;
  auto insert_pinned = [&](int i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("y" + std::to_string(i), /*charge*/ kUnit, &h));
    held.push_back(h);
  };
  int inserts = 0;
  for (; inserts < 3; ++inserts) {
    insert_pinned(inserts);
  }
  // The three inserts visited more than 237 aside entries, so p300 has been
  // passed and moved behind the entries the walk has yet to visit, with the
  // ones passed before it ahead of it. Release it. A walk that ended at the
  // aside tail would leave it about 236 entries from the head, for the two
  // aside checks per eviction to reach.
  ASSERT_TRUE(ContainsForTest("p300"));
  EXPECT_FALSE(cache_->Release(pinned[300], true, false));
  pinned[300] = nullptr;
  while ((ContainsForTest("p300") ||
          ContainsForTest("p" + std::to_string(kEntries - 1))) &&
         inserts < kEntries) {
    insert_pinned(inserts++);
  }
  EXPECT_FALSE(ContainsForTest("p300"));
  EXPECT_FALSE(ContainsForTest("p" + std::to_string(kEntries - 1)));
  // One walk over the whole list after the second release, at most two
  // chunks of 64 per eviction call.
  EXPECT_LE(inserts, 3 + kAside / 64 + 2);
  for (S3FifoHandle* h : pinned) {
    if (h != nullptr) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  }
  for (S3FifoHandle* h : held) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
}

// Under strict_capacity_limit an insert fails only when the unreferenced
// entries cannot make room (the strict_capacity_limit contract in
// include/rocksdb/cache.h), so the aside walk is not bounded there, as
// HyperClockCache disables its eviction_effort_cap under strict: the first
// insert after the aside tail's release walks the whole list, evicts the tail
// and is not refused.
TEST_F(S3FifoCacheTest, StrictAsideWalkVisitsWholeList) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  const std::string tail = "p" + std::to_string(kEntries - 1);
  NewCache(/*capacity*/ kEntries * kUnit, /*strict*/ true);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Sets p64..p1999 aside; x, without a handle, is dropped.
  ASSERT_OK(Insert("x", /*charge*/ kUnit));
  ASSERT_FALSE(ContainsForTest("x"));
  ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
  EXPECT_FALSE(cache_->Release(pinned.back(), true, false));
  pinned.pop_back();
  S3FifoHandle* h = nullptr;
  ASSERT_OK(Insert("y", /*charge*/ kUnit, &h));
  pinned.push_back(h);
  EXPECT_FALSE(ContainsForTest(tail));
  EXPECT_EQ(kEntries * kUnit, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetStats().aside_walks_cut_short);
  for (S3FifoHandle* p : pinned) {
    EXPECT_FALSE(cache_->Release(p, true, false));
  }
}

// A walk an eviction stopped at the bound continues by one chunk every
// kAsideOwedEvictionsPerChunk (4) later evictions, also in evictions whose
// need the queue meets, so released entries deep in the aside list do not stay
// charged while newer entries are evicted ahead of them. Here the walk is cut
// short, then the queue's own entries are released and later inserts are met
// from the queue; the released aside tail still leaves the aside list within
// four evictions per chunk of the walk's length.
TEST_F(S3FifoCacheTest, AsideWalkContinuesAfterNeedIsMet) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  NewCache(/*capacity*/ kEntries * kUnit);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p1999 aside; x is dropped.
  ASSERT_OK(Insert("x", /*charge*/ kUnit));
  ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
  // The aside tail's release starts a walk; the pinned insert y falls short
  // and stops it at the bound.
  EXPECT_FALSE(cache_->Release(pinned[kEntries - 1], true, false));
  pinned[kEntries - 1] = nullptr;
  S3FifoHandle* y = nullptr;
  ASSERT_OK(Insert("y", /*charge*/ kUnit, &y));
  ASSERT_GE(cache_->GetStats().aside_walks_cut_short, 1);
  ASSERT_EQ(1, cache_->TEST_GetAsideUnpinned());
  // Releasing the queue's entries lets each later insert's need be met from
  // the queue.
  for (int i = 0; i < 64; ++i) {
    EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    pinned[i] = nullptr;
  }
  int inserts = 0;
  while (cache_->TEST_GetAsideUnpinned() > 0 && inserts < 1000) {
    ASSERT_OK(Insert("z" + std::to_string(inserts++), /*charge*/ kUnit));
  }
  EXPECT_EQ(0, cache_->TEST_GetAsideUnpinned());
  EXPECT_LE(inserts, 4 * (kAside / 64 + 2));
  EXPECT_FALSE(cache_->Release(y, true, false));
  for (S3FifoHandle* p : pinned) {
    if (p != nullptr) {
      EXPECT_FALSE(cache_->Release(p, true, false));
    }
  }
}

// A release noticed while a walk is owed extends what the walk owes to the
// whole aside list. Entries the owed walk has already passed sit behind the
// entries it has yet to visit; without the extension a released one among them
// would be reached only by the kAsideChecksPerEviction (2) checks per eviction
// once the debt is paid. Here the walk is cut short and has nearly paid its
// debt when p1800, which it passed, is released; later inserts are met from
// the queue, and both released entries leave the aside list within four
// evictions per chunk of the list's length.
TEST_F(S3FifoCacheTest, AsideReleaseDuringOwedWalkIsOwed) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  NewCache(/*capacity*/ kEntries * kUnit);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p1999 aside; x is dropped.
  ASSERT_OK(Insert("x", /*charge*/ kUnit));
  ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
  // The aside tail's release starts a walk; the pinned insert y falls short
  // and stops it at the bound.
  EXPECT_FALSE(cache_->Release(pinned[kEntries - 1], true, false));
  pinned[kEntries - 1] = nullptr;
  S3FifoHandle* y = nullptr;
  ASSERT_OK(Insert("y", /*charge*/ kUnit, &y));
  ASSERT_GE(cache_->GetStats().aside_walks_cut_short, 1);
  // Releasing the queue's entries lets each later insert's need be met from
  // the queue. The owed walk continues until it owes less than a chunk; it
  // has then passed p1800, which sits behind the entries it has yet to visit.
  for (int i = 0; i < 64; ++i) {
    EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    pinned[i] = nullptr;
  }
  int inserts = 0;
  while (cache_->TEST_GetAsideOwed() >= 64 && inserts < 2000) {
    ASSERT_OK(Insert("w" + std::to_string(inserts++), /*charge*/ kUnit));
  }
  ASSERT_GT(cache_->TEST_GetAsideOwed(), 0);
  ASSERT_EQ(1, cache_->TEST_GetAsideUnpinned());
  EXPECT_FALSE(cache_->Release(pinned[1800], true, false));
  pinned[1800] = nullptr;
  ASSERT_EQ(2, cache_->TEST_GetAsideUnpinned());
  inserts = 0;
  while (cache_->TEST_GetAsideUnpinned() > 0 && inserts < 2000) {
    ASSERT_OK(Insert("z" + std::to_string(inserts++), /*charge*/ kUnit));
  }
  EXPECT_EQ(0, cache_->TEST_GetAsideUnpinned());
  EXPECT_LE(inserts, 4 * (kAside / 64 + 2));
  EXPECT_FALSE(cache_->Release(y, true, false));
  for (S3FifoHandle* p : pinned) {
    if (p != nullptr) {
      EXPECT_FALSE(cache_->Release(p, true, false));
    }
  }
}

// The extension above happens at most once per walk cut short: with releases
// that never stop, each would otherwise extend the debt to the whole list
// again, and a chunk would return every kAsideOwedEvictionsPerChunk-th
// eviction for as long as they continue. Here, after the owed walk has nearly
// paid its debt, one aside entry is released before every insert; the debt
// is still paid within four evictions per chunk of the list's length.
TEST_F(S3FifoCacheTest, AsideOwedExtensionIsBounded) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  constexpr int kAside = kEntries - 64;
  NewCache(/*capacity*/ kEntries * kUnit);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ kUnit, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p1999 aside; x is dropped.
  ASSERT_OK(Insert("x", /*charge*/ kUnit));
  ASSERT_EQ(kAside, cache_->TEST_GetAsideSize());
  // The aside tail's release starts a walk; the pinned insert y falls short
  // and stops it at the bound.
  EXPECT_FALSE(cache_->Release(pinned[kEntries - 1], true, false));
  pinned[kEntries - 1] = nullptr;
  S3FifoHandle* y = nullptr;
  ASSERT_OK(Insert("y", /*charge*/ kUnit, &y));
  ASSERT_GE(cache_->GetStats().aside_walks_cut_short, 1);
  // Later inserts are met from the queue.
  for (int i = 0; i < 64; ++i) {
    EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    pinned[i] = nullptr;
  }
  int inserts = 0;
  while (cache_->TEST_GetAsideOwed() >= 64 && inserts < 2000) {
    ASSERT_OK(Insert("w" + std::to_string(inserts++), /*charge*/ kUnit));
  }
  ASSERT_GT(cache_->TEST_GetAsideOwed(), 0);
  inserts = 0;
  for (int i = 100; cache_->TEST_GetAsideOwed() > 0 && i < 1000; ++i) {
    EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    pinned[i] = nullptr;
    ASSERT_OK(Insert("z" + std::to_string(inserts++), /*charge*/ kUnit));
  }
  EXPECT_EQ(0, cache_->TEST_GetAsideOwed());
  EXPECT_LE(inserts, 4 * (kAside / 64 + 2));
  EXPECT_FALSE(cache_->Release(y, true, false));
  for (S3FifoHandle* p : pinned) {
    if (p != nullptr) {
      EXPECT_FALSE(cache_->Release(p, true, false));
    }
  }
}

// A release alone does not make evictions walk the aside list: while no walk
// is owed (none was cut short), an eviction whose need the queue meets checks
// only kAsideChecksPerEviction (2) aside entries, so a released entry further
// down waits for an eviction that falls short. With pins and releases that
// never stop, a chunk per eviction would cost about as much as the insert.
TEST_F(S3FifoCacheTest, AsideReleaseAloneDoesNotWalkWhenQueueMeetsNeed) {
  constexpr int kEntries = 200;
  NewCache(/*capacity*/ kEntries);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  // Rotates p0..p63 and sets p64..p199 aside; x is dropped.
  ASSERT_OK(Insert("x", /*charge*/ 1));
  ASSERT_EQ(kEntries - 64, cache_->TEST_GetAsideSize());
  // p70, the seventh aside entry, is released: past the two aside checks but
  // within one chunk. The queue's entries are released so the next insert's
  // need is met from the queue.
  EXPECT_FALSE(cache_->Release(pinned[70], true, false));
  pinned[70] = nullptr;
  for (int i = 0; i < 64; ++i) {
    EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    pinned[i] = nullptr;
  }
  ASSERT_OK(Insert("z", /*charge*/ 1));
  EXPECT_EQ(1, cache_->TEST_GetAsideUnpinned());
  EXPECT_EQ(0, cache_->GetStats().aside_walks_cut_short);
  for (S3FifoHandle* p : pinned) {
    if (p != nullptr) {
      EXPECT_FALSE(cache_->Release(p, true, false));
    }
  }
}

// The last Release of an entry can race with eviction setting it aside: it
// checks the aside flag before SetAside sets it, so it does not flag the
// shard. SetAside then sees the unref itself, and the entry stays within
// eviction's reach.
TEST_F(S3FifoCacheTest, AsideEntryReleasedWhileSetAsideIsEvictable) {
  NewCache(/*capacity*/ 200);
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 200; ++i) {
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p" + std::to_string(i), /*charge*/ 1, &h));
    pinned.push_back(h);
  }
  // p0..p63 rotate; the tenth entry set aside, p73, is released between
  // its move and its flag.
  int set_aside = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::SetAside:BeforeFlag", [&](void* arg) {
        if (++set_aside == 10) {
          ASSERT_EQ(pinned[73], arg);
          EXPECT_FALSE(cache_->Release(pinned[73], true, false));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  // All other entries are pinned, and the two aside checks ran before
  // anything was set aside, so only the chunked aside walk (EvictNeed) can
  // make room for x.
  ASSERT_OK(Insert("x"));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_TRUE(ContainsForTest("x"));
  EXPECT_FALSE(ContainsForTest("p73"));
  EXPECT_EQ(135, cache_->TEST_GetAsideSize());
  EXPECT_EQ(199, cache_->GetPinnedUsage());
  for (int i = 0; i < 200; ++i) {
    if (i != 73) {
      EXPECT_FALSE(cache_->Release(pinned[i], true, false));
    }
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}
#endif  // !NDEBUG

// Inserts prefix0..prefix<n-1> and returns the highest slot index any of
// them landed in, counted from slot 0 (the probation queue's dummy head).
size_t InsertNAndGetHighestSlot(S3FifoCacheTest* t, const std::string& prefix,
                                int n) {
  t->InsertN(prefix, n);
  size_t highest = 0;
  for (int i = 0; i < n; ++i) {
    S3FifoHandle* h = t->Lookup(prefix + std::to_string(i));
    EXPECT_NE(nullptr, h);
    if (h != nullptr) {
      highest = std::max(highest, t->cache_->TEST_IndexOf(h));
      t->cache_->Release(h, true, false);
    }
  }
  return highest;
}

// EraseUnRefEntries returns an emptied table to its initial homes and their
// charge, but never below a slot still in use, here a pinned entry erased
// from the table. Slots 0 and 1 are the queues' dummy heads, so slot i needs
// i - 1 homes. The table grows again afterwards.
TEST_F(S3FifoCacheTest, EraseUnRefEntriesShrinksEmptyTable) {
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kFullChargeCacheMetadata);
  const size_t baseline_usage = cache_->GetUsage();
  const size_t initial_homes = cache_->GetTableAddressCount();
  const size_t highest = InsertNAndGetHighestSlot(this, "k", 100);
  const size_t grown = cache_->GetTableAddressCount();
  ASSERT_GT(highest - 1, initial_homes);
  std::string pinned_key;
  for (int i = 0; i < 100 && pinned_key.empty(); ++i) {
    S3FifoHandle* h = Lookup("k" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    if (cache_->TEST_IndexOf(h) == highest) {
      pinned_key = "k" + std::to_string(i);
    }
    cache_->Release(h, true, false);
  }
  S3FifoHandle* pinned = Lookup(pinned_key);
  ASSERT_NE(nullptr, pinned);

  // An entry left in the table: no shrink.
  cache_->EraseUnRefEntries();
  EXPECT_EQ(1, cache_->GetOccupancyCount());
  EXPECT_EQ(grown, cache_->GetTableAddressCount());

  // Erased but pinned: the table is empty but keeps the entry's slot, and
  // stays fully charged.
  Erase(pinned_key);
  cache_->EraseUnRefEntries();
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_EQ(highest - 1, cache_->GetTableAddressCount());
  EXPECT_TRUE(cache_->TEST_FreeListMatchesTable());
  // Pinned usage includes the detached entry's share of the table
  // (TableChargeFor(1)), which the metadata charge also covers.
  EXPECT_EQ(
      cache_->GetUsage(),
      cache_->GetPinnedUsage() - S3FifoCacheShard::TableChargeFor(1) +
          S3FifoCacheShard::MetaChargeFor(cache_->GetTableAddressCount()));

  EXPECT_TRUE(cache_->Release(pinned, true, false));
  cache_->EraseUnRefEntries();
  EXPECT_EQ(initial_homes, cache_->GetTableAddressCount());
  EXPECT_EQ(baseline_usage, cache_->GetUsage());

  InsertN("k", 100);
  EXPECT_EQ(grown, cache_->GetTableAddressCount());
  for (int i = 0; i < 100; ++i) {
    EXPECT_TRUE(LookupBool("k" + std::to_string(i)));
  }
}

// An insert whose own eviction empties the shard cannot shrink the table past
// the evicted entries' slots: they are retired only after the shard mutex is
// released, so the table stays grown. The next insert that finds the shard
// empty shrinks it back to its initial homes.
TEST_F(S3FifoCacheTest, InsertThatEmptiesShardShrinksTableOnlyLater) {
  NewCache(/*capacity*/ 100);
  InsertN("k", 100);
  const size_t grown = cache_->GetTableAddressCount();
  ASSERT_GT(grown, 64);
  ASSERT_OK(Insert("big", /*charge*/ 100));
  EXPECT_EQ(1, cache_->GetOccupancyCount());
  EXPECT_GT(cache_->GetTableAddressCount(), 64);
  Erase("big");
  ASSERT_OK(Insert("x"));
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_TRUE(ContainsForTest("x"));
}

// An insert that fits beside the initial table but not beside the grown one
// cannot be admitted by evicting (see the test above). Under
// strict_capacity_limit, or without a handle, it is refused or dropped without
// evicting, rather than emptying the shard for nothing.
TEST_F(S3FifoCacheTest, InsertThatFitsOnlyBesideInitialTableEvictsNothing) {
  constexpr size_t kCapacity = size_t{1} << 20;
  // 16 bytes, so no heap key adds to its charge.
  const std::string big = "0123456789abcdef";
  for (bool strict : {true, false}) {
    SCOPED_TRACE(strict);
    NewCache(kCapacity, strict, kFullChargeCacheMetadata);
    // The largest charge that fits beside the initial table.
    const size_t fits_initial_table = kCapacity - cache_->GetUsage();
    InsertN("k", 300);
    ASSERT_GT(cache_->GetTableAddressCount(), 64);
    const size_t usage = cache_->GetUsage();
    if (strict) {
      S3FifoHandle* h = nullptr;
      EXPECT_TRUE(Insert(big, fits_initial_table, &h).IsMemoryLimit());
      EXPECT_EQ(nullptr, h);
      EXPECT_EQ(300, cache_->GetOccupancyCount());
      // CreateStandalone never shrinks the table: refused without evicting.
      EXPECT_EQ(nullptr, cache_->CreateStandalone(
                             big, kNullUniqueId64x2, nullptr,
                             &kNoopCacheItemHelper, fits_initial_table,
                             /*allow_uncharged*/ false));
      EXPECT_EQ(300, cache_->GetOccupancyCount());
    }
    EXPECT_OK(Insert(big, fits_initial_table));
    EXPECT_FALSE(ContainsForTest(big));
    EXPECT_EQ(300, cache_->GetOccupancyCount());
    EXPECT_EQ(usage, cache_->GetUsage());
  }
}

#ifndef NDEBUG
// A Lookup in flight holds back reclamation of every slot retired since it
// started, so EraseUnRefEntries shrinks the table only down to the highest
// of those slots; once the Lookup finishes (missing the erased key), the
// table returns to its initial homes and charge.
TEST_F(S3FifoCacheTest, ShrinkKeepsSlotsOfInFlightLookup) {
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kFullChargeCacheMetadata);
  const size_t baseline_usage = cache_->GetUsage();
  const size_t initial_homes = cache_->GetTableAddressCount();
  const size_t highest = InsertNAndGetHighestSlot(this, "k", 100);
  ASSERT_GT(highest - 1, initial_homes);
  S3FifoHandle* found = nullptr;
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found", [&] { found = Lookup("k0"); },
      [&] {
        cache_->EraseUnRefEntries();
        EXPECT_EQ(0, cache_->GetOccupancyCount());
        EXPECT_EQ(highest - 1, cache_->GetTableAddressCount());
      });
  EXPECT_EQ(nullptr, found);
  cache_->EraseUnRefEntries();
  EXPECT_EQ(initial_homes, cache_->GetTableAddressCount());
  EXPECT_EQ(baseline_usage, cache_->GetUsage());
}
#endif  // !NDEBUG

#ifndef NDEBUG
// The periodic reader scan runs after the shard lock is released. Reclaim
// still scans under the lock on three rarer paths: an insert that finds no
// free slot, EvictionCannotMakeRoom and ShrinkTableIfEmpty.
TEST_F(S3FifoCacheTest, ReaderScanRunsOutsideShardLock) {
  NewCache(/*capacity*/ 1000);
  bool completed = false;
  port::Thread locker;
  RunWhileParked(
      "S3FifoCacheShard::ScanReaders",
      [&] {
        ASSERT_OK(Insert("k"));
        Erase("k");
        // Two kReclaimInterval rounds.
        for (int i = 0; i < 2 * 16; ++i) {
          Erase("missing" + std::to_string(i));
        }
      },
      [&] {
        // TEST_GetProbationSize takes mutex_ (GetUsage does not), so it
        // blocks if the parked scan holds the lock.
        completed = FinishesBeforeTimeout(
            [&] { cache_->TEST_GetProbationSize(); }, &locker);
      });
  // The parked scan has resumed, so a blocked locker can finish now.
  locker.join();
  EXPECT_TRUE(completed);
}

// A scan's result frees only the batches stamped before the scan was
// asked for. Here a scan that found no reader is still pending when a
// Lookup starts and the entry it stands on is erased; that slot is not
// reused while the Lookup is in flight, so the Lookup misses instead of
// taking a ref on the entry that would reuse the slot.
TEST_F(S3FifoCacheTest, ReaderScanCoversOnlyEarlierBatches) {
  NewCache(/*capacity*/ 1000);
  std::atomic<int> scans{0};
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::ScanReaders",
                                        [&](void*) { scans.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  auto erase_until_scans = [&](int target) {
    for (int i = 0; scans.load() < target; ++i) {
      ASSERT_LT(i, 1000);
      Erase("missing" + std::to_string(i));
    }
  };
  ASSERT_OK(Insert("x"));
  ASSERT_OK(Insert("b"));
  Erase("x");
  // Ends right after a scan that saw no reader; its result is not applied
  // yet.
  erase_until_scans(1);
  SyncPoint::GetInstance()->DisableProcessing();

  S3FifoHandle* found = nullptr;
  RunWhileParked(
      "S3FifoCacheShard::Lookup:Found", [&] { found = Lookup("b"); },
      [&] {
        Erase("b");
        SyncPoint::GetInstance()->SetCallBack(
            "S3FifoCacheShard::ScanReaders",
            [&](void*) { scans.fetch_add(1); });
        SyncPoint::GetInstance()->EnableProcessing();
        // Applies the pending result, then scans twice more with the
        // Lookup in flight.
        erase_until_scans(3);
        SyncPoint::GetInstance()->DisableProcessing();
        // An entry with b's hash: it would land in b's slot were that slot
        // already free.
        ASSERT_OK(cache_->Insert("b2", S3FifoCacheShard::ComputeHash("b", 0),
                                 nullptr, &kNoopCacheItemHelper, 1, nullptr,
                                 Cache::Priority::LOW));
      });
  EXPECT_EQ(nullptr, found);
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

namespace {
// Runs a Lookup from its destructor, which runs after the thread's
// ThreadReaderHolder is destroyed when the object was constructed first.
struct LookupAtThreadExit {
  std::function<void()> fn;
  ~LookupAtThreadExit() {
    if (fn) {
      fn();
    }
  }
};
LookupAtThreadExit& ThreadExitLookup() {
  thread_local LookupAtThreadExit lookup;
  return lookup;
}
}  // namespace

// A Lookup made after the calling thread released its reader (from a
// later thread_local destructor) announces itself in a reader no other
// thread uses, so a thread that adopts the released reader cannot clear
// the announcement and let the Lookup's slot be reclaimed under it.
TEST_F(S3FifoCacheTest, LookupAtThreadExitKeepsItsAnnouncement) {
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kFullChargeCacheMetadata);
  const size_t initial_homes = cache_->GetTableAddressCount();
  const size_t highest = InsertNAndGetHighestSlot(this, "k", 100);
  ASSERT_GT(highest - 1, initial_homes);
  std::string late_key;
  for (int i = 0; i < 100 && late_key.empty(); ++i) {
    S3FifoHandle* h = Lookup("k" + std::to_string(i));
    ASSERT_NE(nullptr, h);
    if (cache_->TEST_IndexOf(h) == highest) {
      late_key = "k" + std::to_string(i);
    }
    cache_->Release(h, true, false);
  }

  S3FifoHandle* found = nullptr;
  std::atomic<bool> armed{false};
  std::promise<void> reached;
  std::promise<void> resume;
  std::shared_future<void> resumed = resume.get_future().share();
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::Lookup:Found",
                                        [&](void*) {
                                          if (armed.exchange(false)) {
                                            reached.set_value();
                                            resumed.wait();
                                          }
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  port::Thread exiting([&] {
    // Constructed before the thread's first Lookup creates its reader, so
    // destroyed after it.
    ThreadExitLookup().fn = [&] {
      armed.store(true);
      found = Lookup(late_key);
    };
    EXPECT_TRUE(LookupBool(late_key));
  });
  ASSERT_EQ(std::future_status::ready,
            reached.get_future().wait_for(kExpectedEventTimeout));
  // Another thread, likely adopting the released reader, looks up and
  // finishes; then every entry is erased and the table shrinks, but not
  // below the slot the exiting thread's Lookup stands on.
  port::Thread([&] { EXPECT_TRUE(LookupBool("k0")); }).join();
  cache_->EraseUnRefEntries();
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_EQ(highest - 1, cache_->GetTableAddressCount());
  EXPECT_TRUE(cache_->TEST_FreeListMatchesTable());
  resume.set_value();
  exiting.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_EQ(nullptr, found);
  cache_->EraseUnRefEntries();
  EXPECT_EQ(initial_homes, cache_->GetTableAddressCount());
}
#endif  // !NDEBUG

// Lookups, inserts, erases and releases race EraseUnRefEntries and the table
// shrinks it makes: every value a holder reads is alive and its own, every
// value is deleted exactly once, and once all pins are released the cache
// is back to its initial table charge.
TEST_F(S3FifoCacheTest, ConcurrentShrinkKeepsLifetimeExact) {
  // Heap keys, then 16-byte keys (the production path).
  for (bool hashed_keys : {false, true}) {
    SCOPED_TRACE(hashed_keys ? "16-byte keys" : "heap keys");
    StressHashedKeys().store(hashed_keys);
    {
      S3FifoCacheOptions opts = TestS3FifoOptions(
          /*capacity*/ 64 << 10, /*num_shard_bits*/ 1,
          /*strict_capacity_limit*/ false, kFullChargeCacheMetadata);
      std::shared_ptr<Cache> cache = opts.MakeSharedCache();
      ASSERT_NE(nullptr, cache);
      const size_t baseline_usage = cache->GetUsage();
      constexpr int kThreads = 6;
      std::vector<port::Thread> threads;
      threads.reserve(kThreads);
      for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&cache, t] {
          Random rnd(300 + t);
          std::vector<std::pair<Cache::Handle*, uint32_t>> held;
          for (int i = 0; i < 20000; ++i) {
            const uint32_t k = rnd.Skewed(9);
            const std::string key = StressKey(k);
            const uint32_t op = rnd.Uniform(100);
            if (op < 25) {
              Cache::Handle* h = nullptr;
              ASSERT_OK(cache->Insert(key, new StressValue(k), StressHelper(),
                                      64 + rnd.Uniform(512),
                                      rnd.OneIn(2) ? &h : nullptr));
              if (h != nullptr) {
                held.emplace_back(h, k);
              }
            } else if (op < 30) {
              cache->Erase(key);
            } else if (op < 32) {
              cache->EraseUnRefEntries();
            } else if (Cache::Handle* h = cache->Lookup(key)) {
              CheckStressValue(cache.get(), h, k);
              held.emplace_back(h, k);
            }
            if (held.size() > 4 || (!held.empty() && rnd.OneIn(2))) {
              const size_t idx = rnd.Uniform(static_cast<int>(held.size()));
              CheckStressValue(cache.get(), held[idx].first, held[idx].second);
              cache->Release(held[idx].first,
                             /*erase_if_last_ref*/ rnd.OneIn(10));
              held[idx] = held.back();
              held.pop_back();
            }
          }
          for (const auto& [h, k] : held) {
            CheckStressValue(cache.get(), h, k);
            cache->Release(h);
          }
        });
      }
      for (port::Thread& thread : threads) {
        thread.join();
      }
      EXPECT_EQ(0, cache->GetPinnedUsage());
      cache->EraseUnRefEntries();
      EXPECT_EQ(baseline_usage, cache->GetUsage());
    }
    EXPECT_EQ(0, LiveValues().load());
  }
  StressHashedKeys().store(false);
}

// A shard sets pinned entries aside once one probation pass, or one resident
// call between idle passes, meets more than kPinnedRotationsPerCall of them.
// Here 30 of 501 entries are pinned and one eviction takes three decay laps
// over resident before it evicts. Every one of those laps is idle (decay only),
// so the count resets each lap and the 30 pins are never set aside.
TEST_F(S3FifoCacheTest, ModestPinCountSetsNothingAside) {
  NewCache(/*capacity*/ 600);
  for (int i = 0; i < 500; ++i) {
    ASSERT_OK(Insert("r" + std::to_string(i)));
    HitNTimes("r" + std::to_string(i), 2);
  }
  InsertN("p", 100);
  // Promotes r0..r499, evicts p0.
  ASSERT_OK(Insert("x"));
  ASSERT_FALSE(InProbationForTest("r0"));
  for (int i = 1; i < 100; ++i) {
    const std::string key = "p" + std::to_string(i);
    cache_->Erase(key, S3FifoCacheShard::ComputeHash(key, 0));
  }
  for (int i = 0; i < 500; ++i) {
    HitNTimes("r" + std::to_string(i), 3);
  }
  std::vector<S3FifoHandle*> pinned;
  for (int i = 0; i < 30; ++i) {
    pinned.push_back(Lookup("r" + std::to_string(i)));
    ASSERT_NE(nullptr, pinned.back());
  }
  ASSERT_EQ(501, cache_->GetUsage());
  // Needs one unit; resident pays.
  cache_->SetCapacity(500);
  EXPECT_EQ(500, cache_->GetUsage());
  EXPECT_EQ(0, cache_->TEST_GetAsideSize());
  // x is still cached: fails with kMaxResidentIdlePasses at 3.
  EXPECT_TRUE(ContainsForTest("x"));
  for (S3FifoHandle* h : pinned) {
    cache_->Release(h, true, false);
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
}

#ifndef OS_WIN
namespace {
struct ExitWork {
  S3FifoCacheShard* cache;
  S3FifoHandle* pinned_at_exit;
  std::string lookup_key;
};

// Releases the handle its thread pinned, then pins and releases another
// probation entry. Runs as a pthread key destructor, after the thread's C++
// thread_local destructors and after ThreadLocalPtr's own exit handler.
void RefChangesAtExit(void* arg) {
  auto* work = static_cast<ExitWork*>(arg);
  if (work->pinned_at_exit != nullptr) {
    work->cache->Release(work->pinned_at_exit, true, false);
  }
  const std::string& key = work->lookup_key;
  S3FifoHandle* h =
      work->cache->Lookup(key, S3FifoCacheShard::ComputeHash(key, 0), nullptr,
                          nullptr, Cache::Priority::LOW, nullptr);
  if (h != nullptr) {
    work->cache->Release(h, true, false);
  }
}
}  // namespace

// Lookups and Releases of probation entries from a thread that is exiting
// must not touch per-thread state the thread no longer owns, and must keep
// pinned and unpinned-probation charge exact.
TEST_F(S3FifoCacheTest, RefChangesAtThreadExitStayExact) {
  NewCache(/*capacity*/ 100);
  ASSERT_OK(Insert("a"));
  ASSERT_OK(Insert("b"));
  ASSERT_OK(Insert("c"));
  S3FifoHandle* bystander = Lookup("c");
  ASSERT_NE(nullptr, bystander);
  // Another component's thread-local state, set up before the key below, as
  // in a process where RocksDB's ThreadLocalPtr exit handler runs first.
  ThreadLocalPtr other_component;
  pthread_key_t key;
  ASSERT_EQ(0, pthread_key_create(&key, &RefChangesAtExit));

  ExitWork used_before{cache_, nullptr, "b"};
  std::thread first([&] {
    other_component.Reset(&used_before);
    // Pins a probation entry, released only at exit.
    used_before.pinned_at_exit = Lookup("a");
    ASSERT_NE(nullptr, used_before.pinned_at_exit);
    pthread_setspecific(key, &used_before);
  });
  first.join();
  // This thread pins c throughout: a credit the exiting thread lost would
  // otherwise make the pinned sums negative, which reads as "nothing
  // pinned", exactly what an unpinned shard expects.
  EXPECT_EQ(1, cache_->GetPinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationUsage() - 1,
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationEntries() - 1,
            cache_->TEST_GetProbationUnpinnedEntries());
  EXPECT_FALSE(cache_->Release(bystander, true, false));
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationUsage(),
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationEntries(),
            cache_->TEST_GetProbationUnpinnedEntries());
  ASSERT_EQ(0, pthread_key_delete(key));
}

namespace {
struct InsertAtExitWork {
  S3FifoCacheShard* cache = nullptr;
  S3FifoHandle* handed_out = nullptr;
};

// Runs as a pthread key destructor, after the thread released its reader,
// so each insert with a handle credits the locked counters.
void InsertsWithHandleAtExit(void* arg) {
  auto* work = static_cast<InsertAtExitWork*>(arg);
  S3FifoCacheShard* cache = work->cache;
  auto insert = [cache](const std::string& key, S3FifoHandle** h) {
    return cache->Insert(key, S3FifoCacheShard::ComputeHash(key, 0), nullptr,
                         &kNoopCacheItemHelper, /*charge*/ 1, h,
                         Cache::Priority::LOW);
  };
  S3FifoHandle* h = nullptr;
  // Unpinned by a lock-free Release: the slotless atomics.
  EXPECT_OK(insert("e1", &h));
  EXPECT_FALSE(cache->Release(h, true, false));
  // Unpinned by ReleaseLastRefSlow: the locked counters.
  EXPECT_OK(insert("e2", &h));
  EXPECT_TRUE(cache->Release(h, true, true));
  // Unpinned later by another thread: its ReaderSlot.
  EXPECT_OK(insert("e3", &h));
  work->handed_out = h;
}
}  // namespace

// An insert with a handle from a thread with no ReaderSlot credits the
// locked counters; its unpin, wherever it is credited, cancels it. b stays
// pinned so that a lost credit cannot hide behind the below-zero clamp.
TEST_F(S3FifoCacheTest, SlotlessInsertWithHandleStaysExact) {
  NewCache(/*capacity*/ 100);
  ASSERT_OK(Insert("a"));
  ASSERT_OK(Insert("b"));
  S3FifoHandle* b = Lookup("b");
  ASSERT_NE(nullptr, b);
  pthread_key_t key;
  ASSERT_EQ(0, pthread_key_create(&key, &InsertsWithHandleAtExit));
  InsertAtExitWork work;
  work.cache = cache_;
  std::thread exiting([&] {
    // Takes the thread's reader, which it releases at exit before the key
    // destructor runs.
    EXPECT_TRUE(LookupBool("a"));
    pthread_setspecific(key, &work);
  });
  exiting.join();
  ASSERT_NE(nullptr, work.handed_out);
  // b and e3 are pinned.
  EXPECT_EQ(cache_->TEST_GetProbationUsage() - 2,
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationEntries() - 2,
            cache_->TEST_GetProbationUnpinnedEntries());
  EXPECT_FALSE(cache_->Release(work.handed_out, true, false));
  EXPECT_EQ(cache_->TEST_GetProbationUsage() - 1,
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_FALSE(cache_->Release(b, true, false));
  EXPECT_EQ(cache_->TEST_GetProbationUsage(),
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationEntries(),
            cache_->TEST_GetProbationUnpinnedEntries());
  ASSERT_EQ(0, pthread_key_delete(key));
}

#ifndef NDEBUG
// A thread with no ReaderSlot (here, one that is exiting) credits a
// probation pin without taking the shard mutex, so a hit stays lock-free even
// inside an ApplyToAllEntries callback, which runs under that mutex: a Lookup
// and Release of a probation entry there finish (they deadlocked when the
// credit took the mutex), and the counters stay exact.
TEST_F(S3FifoCacheTest, SlotlessPinCreditTakesNoShardLock) {
  NewCache(/*capacity*/ 100);
  ASSERT_OK(Insert("p"));
  ASSERT_TRUE(InProbationForTest("p"));
  bool hit = false;
  port::Thread waiter;
  const bool finished = FinishesBeforeTimeout(
      [&] {
        port::Thread exiting([&] {
          ThreadExitLookup().fn = [&] {
            size_t state = 0;
            cache_->ApplyToSomeEntries(
                [&](const Slice& /*key*/, Cache::ObjectPtr /*value*/,
                    size_t /*charge*/,
                    const Cache::CacheItemHelper* /*helper*/) {
                  S3FifoHandle* h = Lookup("p");
                  if (h != nullptr) {
                    hit = true;
                    cache_->Release(h, true, false);
                  }
                },
                /*average_entries_per_lock*/ 1000, &state);
          };
          // The thread's first use takes its reader, released at exit before
          // the callback above runs.
          EXPECT_TRUE(LookupBool("p"));
        });
        exiting.join();
      },
      &waiter);
  if (!finished) {
    // Deadlocked: leave the stuck threads behind rather than hang.
    waiter.detach();
    FAIL() << "a slotless pin credit waited for the shard mutex";
  }
  waiter.join();
  EXPECT_TRUE(hit);
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationUsage(),
            cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(cache_->TEST_GetProbationEntries(),
            cache_->TEST_GetProbationUnpinnedEntries());
}
#endif  // !NDEBUG
#endif  // OS_WIN

namespace {
// Threads that each take a ThreadReader (their first S3FifoCache use) and
// hold it until released one at a time; a released thread exits, which frees
// its reader for reuse.
class ReaderHolders {
 public:
  explicit ReaderHolders(int n) : indexes_(n), released_(n, false) {
    threads_.reserve(n);
    for (int i = 0; i < n; ++i) {
      threads_.emplace_back([this, i] {
        const uint32_t index = S3FifoCacheShard::TEST_ThreadReaderIndex();
        std::unique_lock<std::mutex> lock(mu_);
        indexes_[i] = index;
        ++holding_;
        cv_.notify_all();
        cv_.wait(lock, [&] { return released_[i]; });
      });
    }
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [&] { return holding_ == n; });
  }
  ReaderHolders(const ReaderHolders&) = delete;
  ReaderHolders& operator=(const ReaderHolders&) = delete;
  ~ReaderHolders() {
    for (size_t i = 0; i < threads_.size(); ++i) {
      Release(i);
    }
  }

  // The reader indexes, sorted.
  std::vector<uint32_t> SortedIndexes() const {
    std::vector<uint32_t> sorted = indexes_;
    std::sort(sorted.begin(), sorted.end());
    return sorted;
  }

  // Ends the thread holding the reader with this index, freeing the reader.
  void ReleaseIndex(uint32_t index) {
    for (size_t i = 0; i < indexes_.size(); ++i) {
      if (indexes_[i] == index) {
        Release(i);
        return;
      }
    }
    ADD_FAILURE() << "no holder of reader " << index;
  }

 private:
  void Release(size_t i) {
    if (!threads_[i].joinable()) {
      return;
    }
    {
      std::lock_guard<std::mutex> lock(mu_);
      released_[i] = true;
    }
    cv_.notify_all();
    threads_[i].join();
  }

  std::mutex mu_;
  std::condition_variable cv_;
  int holding_ = 0;
  std::vector<uint32_t> indexes_;
  std::vector<bool> released_;
  std::vector<port::Thread> threads_;
};

// Sets the preferred-readers bound and restores the previous one when done.
class PreferredReadersBound {
 public:
  explicit PreferredReadersBound(size_t bound)
      : old_bound_(S3FifoCacheShard::TEST_SetPreferredReaders(bound)) {}
  ~PreferredReadersBound() {
    S3FifoCacheShard::TEST_SetPreferredReaders(old_bound_);
  }
  PreferredReadersBound(const PreferredReadersBound&) = delete;
  PreferredReadersBound& operator=(const PreferredReadersBound&) = delete;

 private:
  size_t old_bound_;
};

// Holds eight readers, then frees the two lowest and the two highest. The
// preferred bound (the ReaderSlot count in production) is set between the
// fourth and fifth lowest, so the freed high readers, the newest and nearest
// the list head, are past it. Restores the bound when done.
class ReaderReuseSetup {
 public:
  ReaderReuseSetup() : holders_(kHolders), sorted_(holders_.SortedIndexes()) {
    bound_ = sorted_[kHolders / 2];
    for (int i : {0, 1, kHolders - 2, kHolders - 1}) {
      holders_.ReleaseIndex(sorted_[i]);
    }
    old_bound_ = S3FifoCacheShard::TEST_SetPreferredReaders(bound_);
  }
  ~ReaderReuseSetup() {
    S3FifoCacheShard::TEST_SetPreferredReaders(old_bound_);
  }

  static constexpr int kHolders = 8;
  uint32_t bound() const { return bound_; }
  uint32_t highest_freed() const { return sorted_[kHolders - 1]; }
  uint32_t second_highest_freed() const { return sorted_[kHolders - 2]; }

 private:
  ReaderHolders holders_;
  std::vector<uint32_t> sorted_;
  uint32_t bound_ = 0;
  size_t old_bound_ = 0;
};
}  // namespace

// Only a thread that pins or unpins a probation entry, or inserts with a
// handle, needs a ReaderSlot chunk (any Lookup takes a ThreadReader). Building
// a cache, SetCapacity and inserts without a handle take neither, including
// inserts whose eviction reads the probation pinned share: a thread with no
// slot in a shard has credited nothing there, so its share is read as zero.
TEST_F(S3FifoCacheTest, UnpinnedOperationsTakeNoReader) {
  port::Thread builder([this] {
    ASSERT_FALSE(S3FifoCacheShard::TEST_HasThreadReader());
    NewCache(/*capacity*/ 100);
    cache_->SetCapacity(100);
    EXPECT_FALSE(S3FifoCacheShard::TEST_HasThreadReader());
    EXPECT_EQ(0, cache_->TEST_ReaderSlotChunks());
  });
  builder.join();
  // Resident non-empty (big promoted) and probation over budget, so each
  // eviction below compares probation's unpinned charge with its budget.
  ASSERT_OK(Insert("big", /*charge*/ 80));
  HitNTimes("big", 2);
  for (int i = 0; i < 20; ++i) {
    ASSERT_OK(Insert("p" + std::to_string(i)));
  }
  ASSERT_OK(Insert("t"));
  ASSERT_TRUE(ContainsForTest("big"));
  ASSERT_FALSE(InProbationForTest("big"));
  const size_t chunks = cache_->TEST_ReaderSlotChunks();
  port::Thread inserter([this, chunks] {
    for (int i = 0; i < 300; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i)));
    }
    cache_->SetCapacity(90);
    EXPECT_FALSE(S3FifoCacheShard::TEST_HasThreadReader());
    EXPECT_EQ(chunks, cache_->TEST_ReaderSlotChunks());
    // An insert with a handle credits its pin to the thread's slot.
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("pinned", /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_TRUE(S3FifoCacheShard::TEST_HasThreadReader());
    EXPECT_FALSE(cache_->Release(h, true, false));
  });
  inserter.join();
}

#ifndef NDEBUG
// Inserts without a handle and SetCapacity install no ReaderSlot chunk in the
// shard, whatever reader the inserting thread gets. The setup runs from a
// thread that has already released its reader (its Lookups credit the
// slotless atomics), so the shard has no chunk when the inserter starts and
// any chunk its unpinned operations install shows in the count; its insert
// with a handle then installs the one chunk its reader needs.
TEST_F(S3FifoCacheTest, UnpinnedOperationsInstallNoSlotChunk) {
  port::Thread setup([this] {
    // Constructed before the thread's reader holder, so it runs after the
    // holder released the reader.
    ThreadExitLookup().fn = [this] { PromoteBigOverFullProbation(); };
    S3FifoCacheShard::TEST_ThreadReaderIndex();
  });
  setup.join();
  ASSERT_NE(nullptr, cache_);
  ASSERT_FALSE(InProbationForTest("big"));
  ASSERT_EQ(0, cache_->TEST_ReaderSlotChunks());
  port::Thread inserter([this] {
    for (int i = 0; i < 300; ++i) {
      ASSERT_OK(Insert("k" + std::to_string(i)));
    }
    cache_->SetCapacity(90);
    EXPECT_FALSE(S3FifoCacheShard::TEST_HasThreadReader());
    EXPECT_EQ(0, cache_->TEST_ReaderSlotChunks());
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("pinned", /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_EQ(1, cache_->TEST_ReaderSlotChunks());
    EXPECT_FALSE(cache_->Release(h, true, false));
  });
  inserter.join();
}
#endif  // !NDEBUG

#ifndef NDEBUG
// ProbationPinned() counts the calling thread's own probation pins exactly
// once, at their live value: it reads the thread's own ReaderSlot, adds the
// pins credited there since the last fold and takes off what that fold read
// from it. A new thread pins y0 before a fold and y1 and y2 after it, holding
// all three. y0 and y1 each find probation's unpinned charge plus 10 over its
// budget of 120 and evict cold1 and cold2; y2 counts the 20 they pin, so
// probation (110 + 10) fits and resident pays, leaving cold3. Without the
// thread's live value, or reading another reader's slot, y2 evicts cold3;
// counting y0 twice, y1 already fits and cold2 stays.
TEST_F(S3FifoCacheTest, OwnPinsCountOnceAtLiveValue) {
  NewCache(/*capacity*/ 1000);
  // 87 hot entries (870) are promoted to resident; probation holds cold1..
  // cold12 and c13 (130, against a budget of 120).
  for (int i = 0; i < 87; ++i) {
    const std::string key = "hot" + std::to_string(i);
    ASSERT_OK(Insert(key, /*charge*/ 10));
    HitNTimes(key, 2);
  }
  for (int i = 0; i < 13; ++i) {
    ASSERT_OK(Insert("cold" + std::to_string(i), /*charge*/ 10));
  }
  ASSERT_OK(Insert("c13", /*charge*/ 10));
  ASSERT_EQ(130, cache_->TEST_GetProbationUsage());
  ASSERT_EQ(120, cache_->TEST_GetProbationBudget());

  // The pinner's reader must not be the first in its ReaderSlot chunk (an
  // index that is a multiple of kReaderSlotsPerChunk, 64), or reading the
  // chunk's first slot instead of its own goes unnoticed. A thread whose
  // reader is first in its chunk keeps that reader and hands the pinning to a
  // new thread, which takes another, so the pinner's reader is not first in
  // its chunk whatever readers earlier tests leave free.
  std::atomic<int> folds{0};
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::FoldSlotsPeriodic:AfterWalk",
      [&](void*) { folds.fetch_add(1); });
  S3FifoHandle* held[3] = {};
  uint32_t pinner_index = 0;
  std::function<void(int)> run_pinner;
  auto pin = [&] {
    ASSERT_OK(Insert("y0", /*charge*/ 10, &held[0]));
    SyncPoint::GetInstance()->EnableProcessing();
    // Stop right after a fold (it reads y0's pin), so that y1 and y2 come
    // before the next.
    for (int i = 0; i < 64 && folds.load() == 0; ++i) {
      Erase("absent");
    }
    ASSERT_EQ(1, folds.load());
    ASSERT_OK(Insert("y1", /*charge*/ 10, &held[1]));
    ASSERT_OK(Insert("y2", /*charge*/ 10, &held[2]));
    EXPECT_EQ(1, folds.load());
  };
  run_pinner = [&](int depth) {
    const uint32_t index = S3FifoCacheShard::TEST_ThreadReaderIndex();
    if (index % 64 == 0 && depth < 16) {
      // Keeps this reader while the next thread takes another.
      port::Thread next([&] { run_pinner(depth + 1); });
      next.join();
      return;
    }
    pinner_index = index;
    pin();
  };
  port::Thread pinner([&] { run_pinner(0); });
  pinner.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_NE(0, pinner_index % 64);

  EXPECT_FALSE(ContainsForTest("cold2"));
  EXPECT_TRUE(ContainsForTest("cold3"));
  int hot = 0;
  for (int i = 0; i < 87; ++i) {
    hot += ContainsForTest("hot" + std::to_string(i)) ? 1 : 0;
  }
  EXPECT_EQ(86, hot);
  for (S3FifoHandle* h : held) {
    if (h != nullptr) {
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  }
}
#endif  // !NDEBUG

#ifndef NDEBUG
// The folded values live in each ReaderSlot chunk, so a shard's fold state is
// its installed chunks and does not grow with the highest reader index that
// ever installed a chunk in it. The pinner's reader is in chunk 2 or later
// whatever readers earlier tests (or repeats) left free: 128 other threads
// hold readers, and while the pinner's index is still below 128 it keeps that
// reader and hands the pinning to a new thread. It installs only its own
// chunk.
TEST_F(S3FifoCacheTest, FoldStateDoesNotGrowWithHighestReader) {
  NewCache(/*capacity*/ 1000);
  ReaderHolders holders(128);
  uint32_t index = 0;
  std::function<void(int)> run_pinner = [&](int depth) {
    const uint32_t mine = S3FifoCacheShard::TEST_ThreadReaderIndex();
    if (mine < 128 && depth < 256) {
      // Keeps this reader while the next thread takes another.
      port::Thread next([&] { run_pinner(depth + 1); });
      next.join();
      return;
    }
    index = mine;
    S3FifoHandle* h = nullptr;
    ASSERT_OK(Insert("p", /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_FALSE(cache_->Release(h, true, false));
  };
  port::Thread pinner([&] { run_pinner(0); });
  pinner.join();
  ASSERT_GE(index, 128);
  ASSERT_EQ(1, cache_->TEST_ReaderSlotChunks());
  // A locked fold, then periodic folds.
  EXPECT_EQ(1, cache_->TEST_GetProbationUnpinnedUsage());
  for (int i = 0; i < 64; ++i) {
    Erase("absent");
  }
  EXPECT_EQ(cache_->TEST_ReaderSlotChunkBytes(), cache_->TEST_FoldStateBytes());
}
#endif  // !NDEBUG

#ifndef NDEBUG
// The periodic fold writes the half of the folded values that is not applied,
// so a locked fold (SetCapacity) that runs between its walk and its apply
// updates the applied half alone: the periodic fold then installs its own
// reading, one walk older but consistent with its sum, and the next fold makes
// the count exact again. Here the pinner pins a (10) before the walk and b (10)
// after it, and SetCapacity folds both while the periodic fold waits.
TEST_F(S3FifoCacheTest, PeriodicFoldAcrossLockedFoldStaysExact) {
  NewCache(/*capacity*/ 1000);
  std::mutex mu;
  std::condition_variable cv;
  int step = 0;  // 1: a pinned; 2: fold parked; 3: b pinned; 4: fold released
  auto wait_for = [&](int s) {
    std::unique_lock<std::mutex> lock(mu);
    cv.wait(lock, [&] { return step >= s; });
  };
  auto advance = [&](int s) {
    std::lock_guard<std::mutex> lock(mu);
    step = s;
    cv.notify_all();
  };
  S3FifoHandle* ha = nullptr;
  S3FifoHandle* hb = nullptr;
  port::Thread pinner([&] {
    ASSERT_OK(Insert("a", /*charge*/ 10, &ha));
    advance(1);
    wait_for(2);
    ASSERT_OK(Insert("b", /*charge*/ 10, &hb));
    advance(3);
  });
  wait_for(1);
  std::atomic<bool> parked{false};
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::FoldSlotsPeriodic:AfterWalk", [&](void*) {
        if (!parked.exchange(true)) {
          advance(2);
          wait_for(4);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  port::Thread folder([&] {
    for (int i = 0; i < 64 && !parked.load(); ++i) {
      Erase("absent");
    }
  });
  wait_for(3);
  pinner.join();
  ASSERT_TRUE(parked.load());
  cache_->SetCapacity(1000);
  advance(4);
  folder.join();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  // Both entries are pinned in probation: none of its charge is unpinned.
  EXPECT_EQ(20, cache_->TEST_GetProbationUsage());
  EXPECT_EQ(0, cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_FALSE(cache_->Release(ha, true, false));
  EXPECT_FALSE(cache_->Release(hb, true, false));
  EXPECT_EQ(20, cache_->TEST_GetProbationUnpinnedUsage());
}
#endif  // !NDEBUG

// A thread's first use reuses a free reader below the ReaderSlot count (one
// with a ReaderSlot in every shard) before a newer, higher one from the list
// head. Otherwise, once a process had run more threads at once than there are
// ReaderSlots, a later thread could get a reader without a slot while a lower
// one was free, and credit its probation pins to the shard-wide
// slotless_pinned_ atomics instead of its own slot until it exits. The bound is
// lowered so that a few threads stand in for 8192.
TEST_F(S3FifoCacheTest, ReaderReusePrefersReadersWithSlots) {
  ReaderReuseSetup setup;
  uint32_t got = std::numeric_limits<uint32_t>::max();
  port::Thread([&] {
    got = S3FifoCacheShard::TEST_ThreadReaderIndex();
  }).join();
  EXPECT_LT(got, setup.bound());
  EXPECT_NE(got, setup.highest_freed());
  EXPECT_NE(got, setup.second_highest_freed());
}

// Threads taking their first reader at the same time each get a distinct
// free reader below the bound while there are enough of them; a lost race
// for one moves on to the next.
TEST_F(S3FifoCacheTest, ReaderReusePrefersReadersWithSlotsInParallel) {
  ReaderReuseSetup setup;
  constexpr int kThreads = 2;
  std::vector<uint32_t> got(kThreads, std::numeric_limits<uint32_t>::max());
  std::atomic<int> ready{0};
  std::atomic<int> taken{0};
  std::vector<port::Thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      ready.fetch_add(1);
      while (ready.load() < kThreads) {
        std::this_thread::yield();
      }
      got[t] = S3FifoCacheShard::TEST_ThreadReaderIndex();
      // Keep the reader until every thread has one: an exited thread's
      // reader would be free for the next thread to take.
      taken.fetch_add(1);
      while (taken.load() < kThreads) {
        std::this_thread::yield();
      }
    });
  }
  for (port::Thread& t : threads) {
    t.join();
  }
  EXPECT_NE(got[0], got[1]);
  for (uint32_t index : got) {
    EXPECT_LT(index, setup.bound());
  }
}

// With no free reader below the bound, a thread still reuses a free one
// rather than create a reader: here the bound is 0, below every reader.
TEST_F(S3FifoCacheTest, ReaderReuseFallsBackToAnyFreeReader) {
  ReaderHolders holders(2);
  const std::vector<uint32_t> sorted = holders.SortedIndexes();
  holders.ReleaseIndex(sorted[1]);
  PreferredReadersBound bound(0);
  const size_t readers = S3FifoCacheShard::TEST_ThreadReaderCount();
  port::Thread([&] { S3FifoCacheShard::TEST_ThreadReaderIndex(); }).join();
  // A new reader would raise the process's reader count; any free reader may
  // be reused, whatever its index.
  EXPECT_EQ(readers, S3FifoCacheShard::TEST_ThreadReaderCount());
}

#ifndef NDEBUG
// The reader scan runs once per ReaderWorkInterval() calls, which grows with
// the readers in the process, so a process with many threads does not make
// every insert pay for visiting all of them. The readers it creates outlive
// it, so later tests in the same process see at least 512 readers (a longer
// ReaderWorkInterval).
TEST_F(S3FifoCacheTest, ReaderScanIntervalGrowsWithReaders) {
  if (sizeof(void*) < 8) {
    // 512 live threads with default stacks would exhaust a 32-bit address
    // space.
    ROCKSDB_GTEST_BYPASS("512 live threads need a 64-bit address space");
    return;
  }
  // Room for a table whose eighth is far above readers / 8.
  NewCache(/*capacity*/ 1 << 20);
  // Threads alive at once each take a reader of their own, and the reader
  // outlives its thread.
  constexpr int kThreads = 512;
  bool started_all = true;
  {
    // A blocking barrier, so waiting threads use no CPU (a spinning one
    // starves thread creation under TSan).
    std::mutex mu;
    std::condition_variable cv;
    int arrived = 0;
    std::vector<port::Thread> threads;
    threads.reserve(kThreads);
    try {
      for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
          EXPECT_EQ(nullptr, Lookup("absent"));
          std::unique_lock<std::mutex> lock(mu);
          if (++arrived >= kThreads) {
            cv.notify_all();
          } else {
            cv.wait(lock, [&] { return arrived >= kThreads; });
          }
        });
      }
    } catch (const std::system_error&) {
      // Thread creation can fail under a thread, pid or address-space
      // limit. Release the threads already started (destroying a joinable
      // thread aborts the process), join them, and skip.
      started_all = false;
      std::lock_guard<std::mutex> lock(mu);
      arrived = kThreads;
      cv.notify_all();
    }
    for (port::Thread& t : threads) {
      t.join();
    }
  }
  if (!started_all) {
    ROCKSDB_GTEST_BYPASS("could not start 512 threads");
    return;
  }
  constexpr int kEntries = 8192;
  constexpr size_t kCharge = 128;
  for (int i = 0; i < kEntries; ++i) {
    ASSERT_OK(Insert("f" + std::to_string(i), kCharge));
  }

  // Every insert from here evicts one entry and retires its slot. With at
  // least 512 readers, a scan is asked for at most once per 64 calls,
  // instead of once per kReclaimInterval (16).
  std::atomic<int> scans{0};
  SyncPoint::GetInstance()->SetCallBack("S3FifoCacheShard::ScanReaders",
                                        [&](void*) { scans.fetch_add(1); });
  SyncPoint::GetInstance()->EnableProcessing();
  for (int i = 0; i < kEntries; ++i) {
    ASSERT_OK(Insert("g" + std::to_string(i), kCharge));
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_LE(scans.load(), kEntries / 64 + 2);
  // Retired slots are still reclaimed: the table holds the newest entries
  // without having grown past what one shard's worth of entries needs.
  EXPECT_GE(scans.load(), 1);
  EXPECT_TRUE(ContainsForTest("g" + std::to_string(kEntries - 1)));
  EXPECT_EQ(kEntries, cache_->GetOccupancyCount());
  EXPECT_LT(cache_->GetTableAddressCount(), 2 * kEntries);
}
#endif  // !NDEBUG

// Slot layout: 42-byte slots, three to a 128-byte group. At every
// position the fields a Lookup reads (key, state, head, chain_next) stay in
// one 64-byte line, and every 2-byte atomic sits at an even offset.
TEST_F(S3FifoCacheTest, SlotLayoutPacksThreePerGroup) {
  EXPECT_EQ(42, sizeof(S3FifoHandle));
  EXPECT_EQ(2, alignof(S3FifoHandle));
  EXPECT_EQ(128, sizeof(S3FifoSlotGroup));
  EXPECT_EQ(128, alignof(S3FifoSlotGroup));
  EXPECT_EQ(3, S3FifoSlotGroup::kSlots);
  S3FifoSlotGroup group;
  const uintptr_t base = reinterpret_cast<uintptr_t>(&group);
  auto offset = [base](const void* p) {
    return static_cast<size_t>(reinterpret_cast<uintptr_t>(p) - base);
  };
  for (size_t r = 0; r < S3FifoSlotGroup::kSlots; ++r) {
    SCOPED_TRACE("slot " + std::to_string(r));
    const S3FifoHandle& h = group.s[r];
    const size_t start = offset(&h);
    EXPECT_EQ(42 * r, start);
    EXPECT_EQ(start + 0, offset(h.key_data));
    EXPECT_EQ(start + 16, offset(&h.state));
    EXPECT_EQ(start + 18, offset(&h.head));
    EXPECT_EQ(start + 20, offset(&h.chain_next));
    EXPECT_EQ(start + 22, offset(h.value_data));
    EXPECT_EQ(start + 30, offset(h.charge_data));
    EXPECT_EQ(start + 34, offset(&h.next));
    EXPECT_EQ(start + 36, offset(&h.prev));
    EXPECT_EQ(start + 38, offset(&h.helper_index));
    EXPECT_EQ(start + 39, offset(&h.flags));
    EXPECT_EQ(start + 40, offset(&h.aside));
    EXPECT_EQ(start + 41, offset(&h.freq));
    const size_t lookup_last = offset(&h.chain_next) + sizeof(h.chain_next) - 1;
    EXPECT_EQ(start / 64, lookup_last / 64);
    for (const void* atomic16 :
         {static_cast<const void*>(&h.state), static_cast<const void*>(&h.head),
          static_cast<const void*>(&h.chain_next)}) {
      EXPECT_EQ(0, offset(atomic16) % 2);
    }
  }
}

// Slot indexes are 16 bits: a shard holds at most kMaxLength homes, whatever
// its capacity, with the aside head (the highest slot index) below kNoLink.
// A shard filled at the cap keeps working: the table stops there, new keys
// cause occupancy eviction, and every entry stays reachable.
TEST_F(S3FifoCacheTest, TableCappedAt16BitSlotIndexes) {
  EXPECT_EQ(65532, S3FifoCacheShard::kMaxLength);
  EXPECT_EQ(0xFFFF, S3FifoCacheShard::kNoLink);
  EXPECT_EQ(S3FifoCacheShard::kMaxLength,
            S3FifoCacheShard::MaxLengthFor(SIZE_MAX));
  if constexpr (sizeof(size_t) > 4) {
    EXPECT_EQ(S3FifoCacheShard::kMaxLength,
              S3FifoCacheShard::MaxLengthFor(size_t{16} << 30));
  }
  // At 64 bytes per home: a capacity worth 65531 homes, just below the cap,
  // gets them all; one worth 65533, just above it, gets the cap (65532).
  EXPECT_EQ(65531, S3FifoCacheShard::MaxLengthFor(65531 * 64));
  EXPECT_EQ(65532, S3FifoCacheShard::MaxLengthFor(65533 * 64));
  // kFirstSlot + kMaxLength + 1 slots, in whole 128-byte groups.
  EXPECT_EQ(21845 * 128, S3FifoCacheShard::ReservationBytes(SIZE_MAX));

  NewCache(/*capacity*/ 64 << 20);
  std::string printable;
  cache_->AppendPrintableOptions(printable);
  EXPECT_NE(std::string::npos,
            printable.find("reserved_homes_per_shard: 65532\n"))
      << printable;
  constexpr int kKeys = 50000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Insert("k" + std::to_string(i)));
  }
  EXPECT_EQ(S3FifoCacheShard::kMaxLength, cache_->GetTableAddressCount());
  const size_t occupancy = cache_->GetOccupancyCount();
  EXPECT_LE(occupancy, S3FifoCacheShard::kMaxLength * 3 / 5 + 1);
  EXPECT_GT(occupancy, S3FifoCacheShard::kMaxLength * 3 / 5 - 64);
  EXPECT_GT(cache_->GetStats().occupancy_evictions, 0);
  EXPECT_TRUE(cache_->TEST_FreeListMatchesTable());
  // Every entry the table holds is found by Lookup, up to the highest slots.
  size_t found = 0;
  size_t highest = 0;
  for (int i = 0; i < kKeys; ++i) {
    S3FifoHandle* h = Lookup("k" + std::to_string(i));
    if (h != nullptr) {
      ++found;
      highest = std::max(highest, cache_->TEST_IndexOf(h));
      EXPECT_FALSE(cache_->Release(h, true, false));
    }
  }
  EXPECT_EQ(occupancy, found);
  EXPECT_GT(highest, size_t{65000});
  EXPECT_LT(highest, size_t{S3FifoCacheShard::kNoLink} - 1);
  EXPECT_TRUE(LookupBool("k" + std::to_string(kKeys - 1)));
  cache_->EraseUnRefEntries();
  EXPECT_EQ(0, cache_->GetOccupancyCount());
  EXPECT_EQ(4, cache_->GetTableAddressCount());
  EXPECT_EQ(0, cache_->GetUsage());
}

// Refs are 14 bits. At the cap a Lookup misses without taking a ref, and Ref
// is refused, so the count never carries into kInCache; Release still
// balances, and the entry is found again once a ref is dropped.
TEST_F(S3FifoCacheTest, LookupAndRefStopAtRefCap) {
  constexpr int kRefCap = (1 << 14) - 1;
  EXPECT_EQ(kRefCap, S3FifoHandle::kRefMask);
  NewCache(/*capacity*/ 100);
  S3FifoHandle* first = nullptr;
  ASSERT_OK(Insert("k", /*charge*/ 1, &first));
  ASSERT_NE(nullptr, first);
  std::vector<S3FifoHandle*> held{first};
  while (held.size() < kRefCap) {
    S3FifoHandle* h = Lookup("k");
    ASSERT_NE(nullptr, h);
    ASSERT_EQ(first, h);
    held.push_back(h);
  }
  S3FifoHandle* over = Lookup("k");
  EXPECT_EQ(nullptr, over);
  if (over != nullptr) {
    held.push_back(over);
  }
  const bool ref_over = cache_->Ref(first);
  EXPECT_FALSE(ref_over);
  if (ref_over) {
    held.push_back(first);
  }
  EXPECT_EQ(1, cache_->GetPinnedUsage());
  EXPECT_EQ(0, cache_->TEST_GetProbationUnpinnedUsage());

  // One ref below the cap, Ref and Lookup work again, up to the cap.
  EXPECT_FALSE(cache_->Release(held.back(), true, false));
  held.pop_back();
  EXPECT_TRUE(cache_->Ref(first));
  held.push_back(first);
  EXPECT_FALSE(cache_->Ref(first));
  EXPECT_FALSE(cache_->Release(held.back(), true, false));
  held.pop_back();
  S3FifoHandle* again = Lookup("k");
  EXPECT_EQ(first, again);
  if (again != nullptr) {
    held.push_back(again);
  }
  EXPECT_EQ(nullptr, Lookup("k"));

  for (S3FifoHandle* h : held) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  EXPECT_EQ(1, cache_->TEST_GetProbationUnpinnedUsage());
  EXPECT_EQ(1, cache_->GetUsage());
  EXPECT_TRUE(InProbationForTest("k"));
  EXPECT_TRUE(LookupBool("k"));
}

// A slot keeps a 32-bit charge. An entry whose total charge is above
// UINT32_MAX is handed out standalone with its full charge (with a handle;
// under strict_capacity_limit only if it fits) or dropped (without one), and
// accounted exactly; one of UINT32_MAX still goes in the table.
TEST_F(S3FifoCacheTest, ChargeAboveUint32GoesStandalone) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kMaxSlotCharge = std::numeric_limits<uint32_t>::max();
  constexpr size_t kBig = size_t{5} << 30;
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kDontChargeCacheMetadata);
  cache_->SetCapacity(size_t{64} << 30);
  auto insert = [this](const std::string& key, CountedValue* value,
                       size_t charge, S3FifoHandle** handle) {
    return cache_->Insert(key, S3FifoCacheShard::ComputeHash(key, 0), value,
                          CountedHelper(), charge, handle,
                          Cache::Priority::LOW);
  };
  auto charge_in_table = [this](const std::string& key) {
    size_t charge = 0;
    size_t state = 0;
    while (state != SIZE_MAX) {
      cache_->ApplyToSomeEntries(
          [&](const Slice& k, Cache::ObjectPtr, size_t c,
              const Cache::CacheItemHelper*) {
            if (k.ToString() == key) {
              charge = c;
            }
          },
          /*average_entries_per_lock*/ 1000, &state);
    }
    return charge;
  };

  CountedValue edge;
  ASSERT_OK(insert("edge", &edge, kMaxSlotCharge, nullptr));
  EXPECT_EQ(kMaxSlotCharge, charge_in_table("edge"));
  EXPECT_EQ(kMaxSlotCharge, cache_->GetUsage());

  // With a handle: standalone, charged in full while held.
  CountedValue big;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(insert("big", &big, kBig, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kBig, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(CountedHelper(), h->GetHelper(cache_->helpers()));
  EXPECT_EQ(kMaxSlotCharge + kBig, cache_->GetUsage());
  EXPECT_EQ(kBig, cache_->GetPinnedUsage());
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_EQ(nullptr, Lookup("big"));
  EXPECT_EQ(1, cache_->GetStats().large_charge_standalone);
  EXPECT_EQ(0, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, big.deletes);
  EXPECT_EQ(kMaxSlotCharge, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());

  // Without a handle: dropped, like an insert into a full table.
  CountedValue dropped;
  ASSERT_OK(insert("dropped", &dropped, kBig, nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_FALSE(ContainsForTest("dropped"));
  EXPECT_EQ(kMaxSlotCharge, cache_->GetUsage());

  // Overwriting a key in the table: the old entry goes, the new one is
  // standalone.
  CountedValue edge2;
  S3FifoHandle* h2 = nullptr;
  Status s = insert("edge", &edge2, kBig, &h2);
  EXPECT_TRUE(s.IsOkOverwritten()) << s.ToString();
  ASSERT_NE(nullptr, h2);
  EXPECT_EQ(1, edge.deletes);
  EXPECT_FALSE(ContainsForTest("edge"));
  EXPECT_EQ(kBig, cache_->GetUsage());
  EXPECT_TRUE(cache_->Release(h2, true, false));
  EXPECT_EQ(1, edge2.deletes);
  EXPECT_EQ(0, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetStats().large_charge_standalone);

  // Under strict_capacity_limit it fits, so it is standalone too (see
  // StrictLargeChargeInsertThatFitsGoesStandalone; one that does not fit is
  // refused, see StrictLargeChargeInsertThatDoesNotFitIsRefused).
  cache_->SetStrictCapacityLimit(true);
  CountedValue kept;
  ASSERT_OK(insert("kept", &kept, 1, nullptr));
  CountedValue strict_big;
  S3FifoHandle* h3 = nullptr;
  ASSERT_OK(insert("strict", &strict_big, kBig, &h3));
  ASSERT_NE(nullptr, h3);
  EXPECT_TRUE(h3->IsStandalone());
  EXPECT_FALSE(ContainsForTest("strict"));
  EXPECT_TRUE(ContainsForTest("kept"));
  EXPECT_EQ(1 + kBig, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetStats().large_charge_standalone);
  EXPECT_TRUE(cache_->Release(h3, true, false));
  EXPECT_EQ(1, strict_big.deletes);
  EXPECT_EQ(1, cache_->GetUsage());
  // The values live on this stack frame: free the cache before they go.
  DeleteCache();
  EXPECT_EQ(1, kept.deletes);
}

// S3FifoCache::GetStats sums every shard counter, including inserts dropped
// for a full helper registry or a full slot table.
TEST_F(S3FifoCacheTest, CacheGetStatsSumsDroppedInserts) {
  constexpr int kHelpers = 300;
  constexpr int kRegistered = 255;
  std::deque<Cache::CacheItemHelper> helpers;
  for (int i = 0; i < kHelpers; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc, &DeleteCounted);
  }
  std::vector<CountedValue> values(kHelpers);
  // Declared before the cache, whose destructor frees the entries still in it
  // through DeleteCounted.
  std::vector<CountedValue> pinned_values(2048);
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 64 << 10, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  auto* fifo = static_cast<S3FifoCache*>(cache.get());
  // Without a handle, each helper past the registry's 255 is dropped.
  for (int i = 0; i < kHelpers; ++i) {
    ASSERT_OK(cache->Insert("h" + std::to_string(i), &values[i], &helpers[i],
                            /*charge*/ 1));
  }
  EXPECT_EQ(kHelpers - kRegistered, fifo->GetStats().helper_overflow_dropped);

  // Every slot pinned: an insert without a handle finds no slot and is
  // dropped.
  std::vector<Cache::Handle*> pinned;
  for (size_t i = 0; i < pinned_values.size(); ++i) {
    Cache::Handle* h = nullptr;
    ASSERT_OK(cache->Insert("p" + std::to_string(i), &pinned_values[i],
                            &helpers[0], /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    pinned.push_back(h);
  }
  CountedValue dropped;
  ASSERT_OK(cache->Insert("x", &dropped, &helpers[0], /*charge*/ 1));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_EQ(1, fifo->GetStats().table_full_dropped);
  EXPECT_EQ(kHelpers - kRegistered, fifo->GetStats().helper_overflow_dropped);
  for (Cache::Handle* h : pinned) {
    cache->Release(h);
  }
}
// S3FifoCache::GetStats sums aside_walks_cut_short: without
// strict_capacity_limit, a pinned insert into a shard whose entries are all
// pinned, with only the aside tail released, cuts its aside walk short.
TEST_F(S3FifoCacheTest, CacheGetStatsSumsAsideWalksCutShort) {
  constexpr size_t kUnit = 512;
  constexpr int kEntries = 2000;
  Cache::CacheItemHelper helper(CacheEntryRole::kMisc, &DeleteCounted);
  // Declared before the cache, whose destructor frees the entries still in it
  // through DeleteCounted.
  std::vector<CountedValue> values(kEntries + 2);
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ kEntries * kUnit, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  auto* fifo = static_cast<S3FifoCache*>(cache.get());
  std::vector<Cache::Handle*> pinned;
  for (int i = 0; i < kEntries; ++i) {
    Cache::Handle* h = nullptr;
    ASSERT_OK(
        cache->Insert("p" + std::to_string(i), &values[i], &helper, kUnit, &h));
    pinned.push_back(h);
  }
  // Sets all but p0..p63 aside; x is dropped.
  ASSERT_OK(cache->Insert("x", &values[kEntries], &helper, kUnit));
  cache->Release(pinned.back());
  pinned.pop_back();
  Cache::Handle* y = nullptr;
  ASSERT_OK(cache->Insert("y", &values[kEntries + 1], &helper, kUnit, &y));
  pinned.push_back(y);
  EXPECT_GE(fifo->GetStats().aside_walks_cut_short, 1);
  for (Cache::Handle* h : pinned) {
    cache->Release(h);
  }
}

// A handle-less insert with a 256th or later distinct helper is counted as
// dropped (helper_overflow_dropped, reported by ReportProblems) also when the
// shard is full, which is when such an insert is not admitted: it evicts
// nothing, since it could not be cached anyway.
TEST_F(S3FifoCacheTest, HelperOverflowDropIsCountedInFullShard) {
  auto log = std::make_shared<S3FifoLogRecorder>();
  constexpr size_t kCapacity = 64 << 10;
  // Declared before the cache, which frees its entries through them.
  std::deque<Cache::CacheItemHelper> helpers;
  for (int i = 0; i < 256; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc, nullptr);
  }
  S3FifoCacheOptions opts = TestS3FifoOptions(kCapacity, /*num_shard_bits*/ 0,
                                              /*strict_capacity_limit*/ false,
                                              kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  auto* fifo = static_cast<S3FifoCache*>(cache.get());
  // Fill the registry with 255 helpers, then the shard to capacity.
  for (int i = 0; i < 255; ++i) {
    ASSERT_OK(cache->Insert("r" + std::to_string(i), nullptr, &helpers[i],
                            /*charge*/ 1));
  }
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(cache->Insert("f" + std::to_string(i), nullptr, &helpers[0],
                            /*charge*/ 1024));
  }
  ASSERT_EQ(kCapacity, cache->GetUsage());
  cache->ReportProblems(log);
  log->Pop();
  ASSERT_EQ(0, fifo->GetStats().helper_overflow_dropped);

  ASSERT_OK(cache->Insert("x", nullptr, &helpers[255], /*charge*/ 1024));
  EXPECT_EQ(nullptr, cache->Lookup("x"));
  EXPECT_EQ(kCapacity, cache->GetUsage());  // nothing evicted for it
  EXPECT_EQ(1, fifo->GetStats().helper_overflow_dropped);
  cache->ReportProblems(log);
  bool uncached = false;
  for (const auto& [level, format] : log->Pop()) {
    if (format.find("not cached") != std::string::npos) {
      uncached = true;
    }
  }
  EXPECT_TRUE(uncached);
}

// Helpers are registered per cache, up to 255 distinct ones, so each slot
// keeps a one-byte index. Every reader (GetCacheItemHelper, Value,
// ApplyToAllEntries, the eviction callback, the deleter) gets the entry's own
// helper back, across shards. An entry with a helper past the 255th is
// standalone (with a handle) or dropped (without one), and the standalone
// ones are counted.
TEST_F(S3FifoCacheTest, HelperRegistryOverflowGoesStandalone) {
  constexpr int kHelpers = 300;
  constexpr int kRegistered = 255;
  std::deque<Cache::CacheItemHelper> helpers;
  for (int i = 0; i < kHelpers; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc, &DeleteCounted);
  }
  std::vector<CountedValue> values(kHelpers);
  auto index_of = [](const Slice& key) {
    return std::stoi(key.ToString().substr(1));
  };
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 64 << 20, /*num_shard_bits*/ 2,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  auto* fifo = static_cast<S3FifoCache*>(cache.get());
  std::vector<Cache::Handle*> standalone;
  for (int i = 0; i < kHelpers; ++i) {
    Cache::Handle* h = nullptr;
    ASSERT_OK(cache->Insert("h" + std::to_string(i), &values[i], &helpers[i],
                            /*charge*/ 1, &h));
    ASSERT_NE(nullptr, h);
    EXPECT_EQ(&helpers[i], cache->GetCacheItemHelper(h)) << i;
    EXPECT_EQ(&values[i], cache->Value(h)) << i;
    if (i < kRegistered) {
      cache->Release(h);
    } else {
      standalone.push_back(h);
    }
  }
  EXPECT_EQ(kHelpers - kRegistered,
            fifo->GetStats().helper_overflow_standalone);
  EXPECT_EQ(0, fifo->GetStats().table_full_standalone);

  int in_table = 0;
  cache->ApplyToAllEntries(
      [&](const Slice& key, Cache::ObjectPtr value, size_t,
          const Cache::CacheItemHelper* helper) {
        const int i = index_of(key);
        EXPECT_LT(i, kRegistered);
        EXPECT_EQ(&helpers[i], helper) << i;
        EXPECT_EQ(&values[i], value) << i;
        ++in_table;
      },
      {});
  EXPECT_EQ(kRegistered, in_table);
  for (int i = 0; i < kHelpers; ++i) {
    Cache::Handle* h = cache->Lookup("h" + std::to_string(i));
    if (i < kRegistered) {
      ASSERT_NE(nullptr, h) << i;
      EXPECT_EQ(&helpers[i], cache->GetCacheItemHelper(h)) << i;
      cache->Release(h);
    } else {
      EXPECT_EQ(nullptr, h) << i;
    }
  }
  for (Cache::Handle* h : standalone) {
    EXPECT_TRUE(cache->Release(h));
  }
  for (int i = kRegistered; i < kHelpers; ++i) {
    EXPECT_EQ(1, values[i].deletes) << i;
  }

  // Without a handle, an unregistered helper's entry is dropped; a
  // registered helper still finds a slot once the registry is full.
  CountedValue dropped;
  ASSERT_OK(cache->Insert("x", &dropped, &helpers[kHelpers - 1], 1));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_EQ(nullptr, cache->Lookup("x"));
  CountedValue late;
  ASSERT_OK(cache->Insert("y", &late, &helpers[7], 1));
  Cache::Handle* y = cache->Lookup("y");
  ASSERT_NE(nullptr, y);
  EXPECT_EQ(&helpers[7], cache->GetCacheItemHelper(y));
  cache->Release(y);
  // Only entries handed out standalone count; the dropped one does not.
  EXPECT_EQ(kHelpers - kRegistered,
            fifo->GetStats().helper_overflow_standalone);

  // Eviction hands each callback its entry's helper, and the deleter of that
  // helper frees the value.
  int evicted = 0;
  cache->SetEvictionCallback(
      [&](const Slice& key, Cache::Handle* h, bool /*was_hit*/) {
        const int i = key == "y" ? 7 : index_of(key);
        EXPECT_EQ(&helpers[i], cache->GetCacheItemHelper(h)) << key.ToString();
        ++evicted;
        return false;
      });
  cache->SetCapacity(0);
  EXPECT_EQ(kRegistered + 1, evicted);
  for (int i = 0; i < kHelpers; ++i) {
    EXPECT_EQ(1, values[i].deletes) << i;
  }
  EXPECT_EQ(1, late.deletes);
}

namespace {
Status InsertWithHelper(S3FifoCacheShard* shard, const std::string& key,
                        CountedValue* value,
                        const Cache::CacheItemHelper* helper, size_t charge,
                        S3FifoHandle** handle) {
  return shard->Insert(key, S3FifoCacheShard::ComputeHash(key, 0), value,
                       helper, charge, handle, Cache::Priority::LOW);
}

// Fills the shard's helper registry: one unpinned, charge-1 entry ("r0" to
// "r254") for each of kMaxHelpers distinct helpers, which must outlive the
// shard. The next distinct helper is slotless.
void FillHelperRegistry(S3FifoCacheShard* shard,
                        std::deque<Cache::CacheItemHelper>* helpers) {
  for (size_t i = 0; i < s3fifo_cache::S3FifoHelperRegistry::kMaxHelpers; ++i) {
    helpers->emplace_back(CacheEntryRole::kMisc);
    const std::string key = "r" + std::to_string(i);
    ASSERT_OK(shard->Insert(key, S3FifoCacheShard::ComputeHash(key, 0), nullptr,
                            &helpers->back(), /*charge*/ 1, nullptr,
                            Cache::Priority::LOW));
  }
  ASSERT_EQ(s3fifo_cache::S3FifoHelperRegistry::kMaxHelpers,
            shard->helpers().size());
}
}  // namespace

// Under strict_capacity_limit, an entry with a charge above UINT32_MAX
// inserted with a handle is handed out standalone when it fits, as
// CreateStandalone would: charged in full while held, not findable, freed on
// release. Unpinned entries are evicted for it first, as for CreateStandalone.
// Without a handle it is still dropped.
TEST_F(S3FifoCacheTest, StrictLargeChargeInsertThatFitsGoesStandalone) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kBig = 5 * kGiB;
  NewCache(/*capacity*/ 1 << 20, /*strict*/ true, kDontChargeCacheMetadata);
  cache_->SetCapacity(64 * kGiB);

  CountedValue kept;
  ASSERT_OK(
      InsertWithHelper(cache_, "kept", &kept, CountedHelper(), 1, nullptr));
  CountedValue big;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "big", &big, CountedHelper(), kBig, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kBig, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(CountedHelper(), h->GetHelper(cache_->helpers()));
  EXPECT_EQ(&big, h->value());
  EXPECT_EQ(1 + kBig, cache_->GetUsage());
  EXPECT_EQ(kBig, cache_->GetPinnedUsage());
  EXPECT_FALSE(ContainsForTest("big"));
  EXPECT_EQ(nullptr, Lookup("big"));
  EXPECT_TRUE(ContainsForTest("kept"));
  EXPECT_EQ(1, cache_->GetStats().large_charge_standalone);
  EXPECT_EQ(0, cache_->GetStats().helper_overflow_standalone);
  EXPECT_EQ(0, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, big.deletes);
  EXPECT_EQ(1, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());

  // Overwriting a key in the table: the old entry goes, the new one is
  // standalone.
  CountedValue big2;
  h = nullptr;
  Status s = InsertWithHelper(cache_, "kept", &big2, CountedHelper(), kBig, &h);
  EXPECT_TRUE(s.IsOkOverwritten()) << s.ToString();
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(1, kept.deletes);
  EXPECT_FALSE(ContainsForTest("kept"));
  EXPECT_EQ(kBig, cache_->GetUsage());
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, big2.deletes);
  EXPECT_EQ(0, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetStats().large_charge_standalone);

  // Fits only once unpinned entries are evicted: they are, and the entry
  // fills the capacity exactly.
  cache_->SetCapacity(kBig + 2 * kGiB);
  std::vector<CountedValue> small(3);
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(InsertWithHelper(cache_, "u" + std::to_string(i), &small[i],
                               CountedHelper(), kGiB, nullptr));
  }
  ASSERT_EQ(3 * kGiB, cache_->GetUsage());
  CountedValue big3;
  h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "big3", &big3, CountedHelper(), kBig, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kBig + 2 * kGiB, cache_->GetUsage());
  EXPECT_EQ(1, small[0].deletes);
  EXPECT_TRUE(ContainsForTest("u1"));
  EXPECT_TRUE(ContainsForTest("u2"));
  EXPECT_EQ(3, cache_->GetStats().large_charge_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, big3.deletes);
  EXPECT_EQ(2 * kGiB, cache_->GetUsage());

  // Without a handle: still dropped, uncounted, and nothing is evicted.
  CountedValue dropped;
  ASSERT_OK(InsertWithHelper(cache_, "dropped", &dropped, CountedHelper(), kBig,
                             nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_FALSE(ContainsForTest("dropped"));
  EXPECT_TRUE(ContainsForTest("u1"));
  EXPECT_TRUE(ContainsForTest("u2"));
  EXPECT_EQ(2 * kGiB, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetStats().large_charge_standalone);

  // Without a handle, when it would fit only once unpinned entries are
  // evicted (room 4 GiB, charge 5 GiB, capacity 6 GiB): still dropped, and
  // nothing is evicted for it.
  cache_->SetCapacity(kBig + kGiB);
  ASSERT_EQ(2 * kGiB, cache_->GetUsage());
  CountedValue dropped2;
  ASSERT_OK(InsertWithHelper(cache_, "dropped2", &dropped2, CountedHelper(),
                             kBig, nullptr));
  EXPECT_EQ(1, dropped2.deletes);
  EXPECT_FALSE(ContainsForTest("dropped2"));
  EXPECT_EQ(0, small[1].deletes);
  EXPECT_EQ(0, small[2].deletes);
  EXPECT_TRUE(ContainsForTest("u1"));
  EXPECT_TRUE(ContainsForTest("u2"));
  EXPECT_EQ(2 * kGiB, cache_->GetUsage());
  EXPECT_EQ(3, cache_->GetStats().large_charge_standalone);
  // The values live on this stack frame: free the cache before they go.
  DeleteCache();
  EXPECT_EQ(1, small[1].deletes);
  EXPECT_EQ(1, small[2].deletes);
}

// Under strict_capacity_limit, an entry with a charge above UINT32_MAX that
// does not fit even after eviction is refused (MemoryLimit, no handle, the
// caller keeps the value), as CreateStandalone refuses it: unpinned entries
// are evicted for it first, unless it can never fit. A refused overwrite
// does not detach the old entry; unless pinned, eviction for the insert may
// still remove it.
TEST_F(S3FifoCacheTest, StrictLargeChargeInsertThatDoesNotFitIsRefused) {
  if (sizeof(size_t) < 8) {
    ROCKSDB_GTEST_BYPASS("charges over 4 GiB need a 64-bit size_t");
    return;
  }
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kBig = 5 * kGiB;
  NewCache(/*capacity*/ 1 << 20, /*strict*/ true, kDontChargeCacheMetadata);
  cache_->SetCapacity(7 * kGiB);

  CountedValue pinned;
  S3FifoHandle* p = nullptr;
  ASSERT_OK(
      InsertWithHelper(cache_, "p", &pinned, CountedHelper(), 3 * kGiB, &p));
  CountedValue unpinned;
  ASSERT_OK(
      InsertWithHelper(cache_, "u", &unpinned, CountedHelper(), kGiB, nullptr));
  ASSERT_EQ(4 * kGiB, cache_->GetUsage());

  CountedValue refused;
  S3FifoHandle* h = nullptr;
  Status s =
      InsertWithHelper(cache_, "big", &refused, CountedHelper(), kBig, &h);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, refused.deletes);
  EXPECT_FALSE(ContainsForTest("big"));
  // "u" was evicted for it; the pinned entry stays.
  EXPECT_EQ(1, unpinned.deletes);
  EXPECT_TRUE(ContainsForTest("p"));
  EXPECT_EQ(3 * kGiB, cache_->GetUsage());
  EXPECT_EQ(3 * kGiB, cache_->GetPinnedUsage());
  EXPECT_EQ(0, cache_->GetStats().large_charge_standalone);

  // A refused overwrite does not detach the old entry, here pinned, so
  // eviction cannot remove it either.
  CountedValue refused2;
  h = nullptr;
  s = InsertWithHelper(cache_, "p", &refused2, CountedHelper(), kBig, &h);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, refused2.deletes);
  EXPECT_EQ(0, pinned.deletes);
  EXPECT_TRUE(LookupBool("p"));
  EXPECT_EQ(3 * kGiB, cache_->GetUsage());

  // Larger than the capacity: refused, and nothing is evicted for it.
  CountedValue unpinned2;
  ASSERT_OK(InsertWithHelper(cache_, "u2", &unpinned2, CountedHelper(), kGiB,
                             nullptr));
  CountedValue never;
  h = nullptr;
  s = InsertWithHelper(cache_, "never", &never, CountedHelper(), 8 * kGiB, &h);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, never.deletes);
  EXPECT_TRUE(ContainsForTest("u2"));
  EXPECT_EQ(4 * kGiB, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetStats().large_charge_standalone);

  EXPECT_FALSE(cache_->Release(p, true, false));
  DeleteCache();
  EXPECT_EQ(1, pinned.deletes);
  EXPECT_EQ(1, unpinned2.deletes);
}

// Under strict_capacity_limit, an entry whose helper is the 256th distinct
// one, inserted with a handle, is handed out standalone when it fits (after
// evicting unpinned entries, as CreateStandalone does), and counted. Without
// a handle it is still dropped.
TEST_F(S3FifoCacheTest, StrictHelperOverflowInsertThatFitsGoesStandalone) {
  NewCache(/*capacity*/ 1000, /*strict*/ true, kDontChargeCacheMetadata);
  std::deque<Cache::CacheItemHelper> helpers;
  FillHelperRegistry(cache_, &helpers);
  ASSERT_EQ(255, cache_->GetUsage());
  const Cache::CacheItemHelper overflow{CacheEntryRole::kMisc, &DeleteCounted};

  CountedValue v;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "o", &v, &overflow, 100, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(&overflow, h->GetHelper(cache_->helpers()));
  EXPECT_EQ(100, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(355, cache_->GetUsage());
  EXPECT_EQ(100, cache_->GetPinnedUsage());
  EXPECT_FALSE(ContainsForTest("o"));
  EXPECT_EQ(nullptr, Lookup("o"));
  EXPECT_TRUE(ContainsForTest("r0"));
  EXPECT_TRUE(ContainsForTest("r254"));
  EXPECT_EQ(1, cache_->GetStats().helper_overflow_standalone);
  EXPECT_EQ(0, cache_->GetStats().large_charge_standalone);
  EXPECT_EQ(0, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, v.deletes);
  EXPECT_EQ(255, cache_->GetUsage());
  EXPECT_EQ(0, cache_->GetPinnedUsage());

  // Fits only once unpinned entries are evicted: they are, and usage stays
  // within capacity.
  CountedValue v2;
  h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "o2", &v2, &overflow, 800, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_LE(cache_->GetUsage(), 1000);
  EXPECT_LT(cache_->GetUsage(), 255 + 800);
  EXPECT_FALSE(ContainsForTest("r0"));
  EXPECT_EQ(2, cache_->GetStats().helper_overflow_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, v2.deletes);
  EXPECT_EQ(0, cache_->GetPinnedUsage());

  // Without a handle: still dropped, uncounted.
  const size_t usage = cache_->GetUsage();
  CountedValue dropped;
  ASSERT_OK(InsertWithHelper(cache_, "d", &dropped, &overflow, 1, nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_FALSE(ContainsForTest("d"));
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetStats().helper_overflow_standalone);

  // Without a handle, when it would fit only once unpinned entries are
  // evicted (a charge of the full capacity, with unpinned entries cached):
  // still dropped, and nothing is evicted for it.
  ASSERT_GT(usage, 0);
  const auto resident_count = [&] {
    size_t n = 0;
    for (size_t i = 0; i < helpers.size(); ++i) {
      n += ContainsForTest("r" + std::to_string(i)) ? 1 : 0;
    }
    return n;
  };
  const size_t resident = resident_count();
  ASSERT_GT(resident, 0);
  CountedValue dropped2;
  ASSERT_OK(
      InsertWithHelper(cache_, "d2", &dropped2, &overflow, 1000, nullptr));
  EXPECT_EQ(1, dropped2.deletes);
  EXPECT_FALSE(ContainsForTest("d2"));
  EXPECT_EQ(usage, cache_->GetUsage());
  EXPECT_EQ(resident, resident_count());
  EXPECT_EQ(2, cache_->GetStats().helper_overflow_standalone);
  DeleteCache();
}

// Under strict_capacity_limit, an entry whose helper is the 256th distinct
// one that does not fit even after eviction is refused (MemoryLimit, no
// handle, the caller keeps the value), as CreateStandalone refuses it:
// unpinned entries are evicted for it first, unless it can never fit.
TEST_F(S3FifoCacheTest, StrictHelperOverflowInsertThatDoesNotFitIsRefused) {
  NewCache(/*capacity*/ 1000, /*strict*/ true, kDontChargeCacheMetadata);
  std::deque<Cache::CacheItemHelper> helpers;
  FillHelperRegistry(cache_, &helpers);
  const Cache::CacheItemHelper overflow{CacheEntryRole::kMisc, &DeleteCounted};

  // Larger than the capacity: refused, and nothing is evicted for it.
  CountedValue never;
  S3FifoHandle* h = nullptr;
  Status s = InsertWithHelper(cache_, "n", &never, &overflow, 1001, &h);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, never.deletes);
  EXPECT_EQ(255, cache_->GetUsage());
  EXPECT_TRUE(ContainsForTest("r0"));

  // A pinned entry with a registered helper leaves too little room once the
  // unpinned entries are evicted.
  S3FifoHandle* p = nullptr;
  ASSERT_OK(cache_->Insert("p", S3FifoCacheShard::ComputeHash("p", 0), nullptr,
                           &helpers[0], 700, &p, Cache::Priority::LOW));
  CountedValue refused;
  h = nullptr;
  s = InsertWithHelper(cache_, "o", &refused, &overflow, 400, &h);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, refused.deletes);
  EXPECT_FALSE(ContainsForTest("o"));
  EXPECT_FALSE(ContainsForTest("r0"));
  EXPECT_TRUE(ContainsForTest("p"));
  EXPECT_EQ(700, cache_->GetUsage());
  EXPECT_EQ(700, cache_->GetPinnedUsage());
  EXPECT_EQ(0, cache_->GetStats().helper_overflow_standalone);
  EXPECT_FALSE(cache_->Release(p, true, false));
  DeleteCache();
}

// Without strict_capacity_limit a slotless entry (either cause) inserted with
// a handle is handed out standalone even past capacity, and one inserted
// without a handle is dropped.
TEST_F(S3FifoCacheTest, NonStrictSlotlessInsertGoesStandalonePastCapacity) {
  NewCache(/*capacity*/ 100, /*strict*/ false, kDontChargeCacheMetadata);
  std::deque<Cache::CacheItemHelper> helpers;
  FillHelperRegistry(cache_, &helpers);
  const Cache::CacheItemHelper overflow{CacheEntryRole::kMisc, &DeleteCounted};
  CountedValue v;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "o", &v, &overflow, 200, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(200, cache_->GetUsage());
  EXPECT_EQ(1, cache_->GetStats().helper_overflow_standalone);
  CountedValue dropped;
  ASSERT_OK(InsertWithHelper(cache_, "d", &dropped, &overflow, 1, nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_EQ(1, cache_->GetStats().helper_overflow_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, v.deletes);
  EXPECT_EQ(0, cache_->GetUsage());

  if (sizeof(size_t) < 8) {
    return;  // Charges over 4 GiB need a 64-bit size_t.
  }
  constexpr size_t kBig = size_t{5} << 30;
  NewCache(/*capacity*/ 1 << 20, /*strict*/ false, kDontChargeCacheMetadata);
  CountedValue big;
  h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "big", &big, CountedHelper(), kBig, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kBig, cache_->GetUsage());
  EXPECT_EQ(1, cache_->GetStats().large_charge_standalone);
  CountedValue dropped2;
  ASSERT_OK(
      InsertWithHelper(cache_, "d", &dropped2, CountedHelper(), kBig, nullptr));
  EXPECT_EQ(1, dropped2.deletes);
  EXPECT_EQ(1, cache_->GetStats().large_charge_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, big.deletes);
  EXPECT_EQ(0, cache_->GetUsage());
}

namespace {
// A table with no free slot: kTableFullHomes (capacity / 64, the table's
// floor, so it tops out there) pinned entries of the given charge, one per
// slot. With every slot pinned, the eviction and growth steps of an insert
// can free or add none.
constexpr int kTableFullHomes = 2048;
constexpr size_t kTableFullCapacity = kTableFullHomes * 64;

void PinEverySlot(S3FifoCacheTest* t, int count, size_t charge,
                  std::vector<S3FifoHandle*>* pins) {
  for (int i = 0; i < count; ++i) {
    S3FifoHandle* h = nullptr;
    const std::string key = "p" + std::to_string(i);
    ASSERT_OK(t->cache_->Insert(key, S3FifoCacheShard::ComputeHash(key, 0),
                                nullptr, &kNoopCacheItemHelper, charge, &h,
                                Cache::Priority::LOW));
    ASSERT_NE(nullptr, h);
    ASSERT_FALSE(h->IsStandalone()) << key;
    pins->push_back(h);
  }
  ASSERT_EQ(kTableFullHomes, t->cache_->GetTableAddressCount());
}

void ReleaseAll(S3FifoCacheTest* t, const std::vector<S3FifoHandle*>& pins) {
  for (S3FifoHandle* h : pins) {
    EXPECT_FALSE(t->cache_->Release(h, true, false));
  }
  EXPECT_EQ(0, t->cache_->GetPinnedUsage());
}
}  // namespace

// Under strict_capacity_limit, a new key inserted with a handle into a table
// with no free slot (every slot pinned, the table at its reserved length) is
// handed out standalone when it fits, as a non-strict one is: charged in full
// while held, not findable, counted in table_full_standalone, freed on
// release. It may fill the capacity exactly. Without a handle it is still
// dropped.
TEST_F(S3FifoCacheTest, StrictFullSlotTableInsertThatFitsGoesStandalone) {
  NewCache(kTableFullCapacity, /*strict*/ true, kDontChargeCacheMetadata);
  std::vector<S3FifoHandle*> pins;
  PinEverySlot(this, kTableFullHomes, /*charge*/ 1, &pins);
  ASSERT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
  ASSERT_EQ(kTableFullHomes, cache_->GetUsage());

  CountedValue v;
  S3FifoHandle* h = nullptr;
  Status s = InsertWithHelper(cache_, "outside", &v, CountedHelper(), 100, &h);
  EXPECT_TRUE(s.ok()) << s.ToString();
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(100, h->GetCharge(kDontChargeCacheMetadata));
  EXPECT_EQ(CountedHelper(), h->GetHelper(cache_->helpers()));
  EXPECT_EQ(&v, h->value());
  EXPECT_EQ(kTableFullHomes + 100, cache_->GetUsage());
  EXPECT_EQ(kTableFullHomes + 100, cache_->GetPinnedUsage());
  EXPECT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
  EXPECT_EQ(kTableFullHomes, cache_->GetTableAddressCount());
  EXPECT_FALSE(ContainsForTest("outside"));
  EXPECT_EQ(nullptr, Lookup("outside"));
  EXPECT_EQ(1, cache_->GetStats().table_full_standalone);
  EXPECT_EQ(0, cache_->GetStats().helper_overflow_standalone);
  EXPECT_EQ(0, cache_->GetStats().large_charge_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, v.deletes);
  EXPECT_EQ(kTableFullHomes, cache_->GetUsage());
  EXPECT_EQ(kTableFullHomes, cache_->GetPinnedUsage());

  // Fills the capacity exactly: accepted. Then one more unit of charge does
  // not fit: refused, nothing charged.
  CountedValue exact;
  h = nullptr;
  s = InsertWithHelper(cache_, "exact", &exact, CountedHelper(),
                       kTableFullCapacity - kTableFullHomes, &h);
  EXPECT_TRUE(s.ok()) << s.ToString();
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kTableFullCapacity, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetStats().table_full_standalone);
  CountedValue over;
  S3FifoHandle* h2 = nullptr;
  s = InsertWithHelper(cache_, "over", &over, CountedHelper(), 1, &h2);
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h2);
  EXPECT_EQ(0, over.deletes);
  EXPECT_EQ(kTableFullCapacity, cache_->GetUsage());
  EXPECT_EQ(2, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, exact.deletes);
  EXPECT_EQ(kTableFullHomes, cache_->GetUsage());

  // Without a handle: dropped (OK), uncounted, nothing charged.
  CountedValue dropped;
  ASSERT_OK(InsertWithHelper(cache_, "dropped", &dropped, CountedHelper(), 1,
                             nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_FALSE(ContainsForTest("dropped"));
  EXPECT_EQ(kTableFullHomes, cache_->GetUsage());
  EXPECT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
  EXPECT_EQ(2, cache_->GetStats().table_full_standalone);

  ReleaseAll(this, pins);
}

// Under strict_capacity_limit, a new key inserted with a handle into a table
// with no free slot that does not fit is refused (MemoryLimit, no handle,
// the caller keeps the value), and nothing is charged or counted. So is one
// larger than the capacity.
TEST_F(S3FifoCacheTest, StrictFullSlotTableInsertThatDoesNotFitIsRefused) {
  NewCache(kTableFullCapacity, /*strict*/ true, kDontChargeCacheMetadata);
  std::vector<S3FifoHandle*> pins;
  PinEverySlot(this, kTableFullHomes, /*charge*/ 60, &pins);
  constexpr size_t kUsage = size_t{kTableFullHomes} * 60;
  ASSERT_EQ(kUsage, cache_->GetUsage());

  // Room is 8192; 9000 does not fit, and every entry is pinned.
  for (size_t charge : {size_t{9000}, kTableFullCapacity + 1}) {
    SCOPED_TRACE("charge=" + std::to_string(charge));
    CountedValue refused;
    S3FifoHandle* h = nullptr;
    Status s = InsertWithHelper(cache_, "refused", &refused, CountedHelper(),
                                charge, &h);
    EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
    EXPECT_EQ(nullptr, h);
    EXPECT_EQ(0, refused.deletes);
    EXPECT_FALSE(ContainsForTest("refused"));
    EXPECT_EQ(kUsage, cache_->GetUsage());
    EXPECT_EQ(kUsage, cache_->GetPinnedUsage());
    EXPECT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
    EXPECT_EQ(0, cache_->GetStats().table_full_standalone);
  }

  ReleaseAll(this, pins);
}

// Under strict_capacity_limit, an overwrite that finds no free slot and fits
// is accepted with a handle as a standalone entry: OkOverwritten, the old
// entry detached (freed at once if unpinned, on its last release if pinned)
// and no longer findable. Without a handle the new value is dropped and the
// old one still detached (OkOverwritten).
TEST_F(S3FifoCacheTest, StrictOverwriteWithoutFreeSlotGoesStandalone) {
  for (int mode = 0; mode < 4; ++mode) {
    const bool old_pinned = (mode & 1) != 0;
    const bool with_handle = (mode & 2) != 0;
    SCOPED_TRACE("old_pinned=" + std::to_string(old_pinned) +
                 " with_handle=" + std::to_string(with_handle));
    NewCache(kTableFullCapacity, /*strict*/ true, kDontChargeCacheMetadata);
    std::vector<S3FifoHandle*> pins;
    PinEverySlot(this, kTableFullHomes - 1, /*charge*/ 1, &pins);
    CountedValue old_value;
    S3FifoHandle* old_handle = nullptr;
    ASSERT_OK(InsertWithHelper(cache_, "k", &old_value, CountedHelper(), 1,
                               old_pinned ? &old_handle : nullptr));
    ASSERT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
    ASSERT_EQ(kTableFullHomes, cache_->GetTableAddressCount());

    CountedValue new_value;
    S3FifoHandle* h = nullptr;
    Status s = InsertWithHelper(cache_, "k", &new_value, CountedHelper(), 100,
                                with_handle ? &h : nullptr);
    EXPECT_TRUE(s.IsOkOverwritten()) << s.ToString();
    EXPECT_EQ(nullptr, Lookup("k"));
    EXPECT_EQ(kTableFullHomes - 1, cache_->GetOccupancyCount());
    EXPECT_EQ(old_pinned ? 0 : 1, old_value.deletes);
    EXPECT_EQ(with_handle ? 0 : 1, new_value.deletes);
    EXPECT_EQ(with_handle ? 1 : 0, cache_->GetStats().table_full_standalone);
    // The pins, the old entry while pinned, and the new one while held.
    EXPECT_EQ(
        kTableFullHomes - 1 + (old_pinned ? 1 : 0) + (with_handle ? 100 : 0),
        cache_->GetUsage());
    EXPECT_LE(cache_->GetUsage(), kTableFullCapacity);
    if (with_handle) {
      ASSERT_NE(nullptr, h);
      EXPECT_TRUE(h->IsStandalone());
      EXPECT_EQ(&new_value, h->value());
      EXPECT_EQ(100, h->GetCharge(kDontChargeCacheMetadata));
      EXPECT_TRUE(cache_->Release(h, true, false));
      EXPECT_EQ(1, new_value.deletes);
    }
    if (old_pinned) {
      EXPECT_TRUE(cache_->Release(old_handle, true, false));
      EXPECT_EQ(1, old_value.deletes);
    }
    EXPECT_EQ(kTableFullHomes - 1, cache_->GetUsage());
    ReleaseAll(this, pins);
    DeleteCache();
  }
}

// Under strict_capacity_limit, a refused overwrite (it does not fit) does
// not detach the old entry: pinned, it stays cached with its value. Unpinned,
// eviction for the insert may still remove it, as for any refused strict
// insert.
TEST_F(S3FifoCacheTest, StrictOverwriteThatDoesNotFitKeepsOldEntry) {
  for (bool old_pinned : {true, false}) {
    SCOPED_TRACE("old_pinned=" + std::to_string(old_pinned));
    NewCache(kTableFullCapacity, /*strict*/ true, kDontChargeCacheMetadata);
    std::vector<S3FifoHandle*> pins;
    PinEverySlot(this, kTableFullHomes - 1, /*charge*/ 60, &pins);
    constexpr size_t kPinned = size_t{kTableFullHomes - 1} * 60;
    CountedValue old_value;
    S3FifoHandle* old_handle = nullptr;
    ASSERT_OK(InsertWithHelper(cache_, "k", &old_value, CountedHelper(), 1000,
                               old_pinned ? &old_handle : nullptr));
    ASSERT_EQ(kTableFullHomes, cache_->GetOccupancyCount());
    ASSERT_EQ(kPinned + 1000, cache_->GetUsage());

    // 9000 does not fit, even with the old entry's 1000 evicted.
    CountedValue new_value;
    S3FifoHandle* h = nullptr;
    Status s =
        InsertWithHelper(cache_, "k", &new_value, CountedHelper(), 9000, &h);
    EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
    EXPECT_EQ(nullptr, h);
    EXPECT_EQ(0, new_value.deletes);
    EXPECT_EQ(0, cache_->GetStats().table_full_standalone);
    if (old_pinned) {
      EXPECT_EQ(0, old_value.deletes);
      S3FifoHandle* found = Lookup("k");
      ASSERT_NE(nullptr, found);
      EXPECT_EQ(&old_value, found->value());
      EXPECT_FALSE(cache_->Release(found, true, false));
      EXPECT_EQ(kPinned + 1000, cache_->GetUsage());
      EXPECT_FALSE(cache_->Release(old_handle, true, false));
    } else {
      // Evicted for the insert, which still did not fit.
      EXPECT_EQ(1, old_value.deletes);
      EXPECT_EQ(nullptr, Lookup("k"));
      EXPECT_EQ(kPinned, cache_->GetUsage());
    }
    ReleaseAll(this, pins);
    DeleteCache();
  }
}

// Without strict_capacity_limit, a new key inserted into a table with no
// free slot: with a handle it is standalone even past capacity;
// without one it is dropped.
TEST_F(S3FifoCacheTest,
       NonStrictFullSlotTableInsertGoesStandalonePastCapacity) {
  NewCache(kTableFullCapacity, /*strict*/ false, kDontChargeCacheMetadata);
  std::vector<S3FifoHandle*> pins;
  PinEverySlot(this, kTableFullHomes, /*charge*/ 60, &pins);
  constexpr size_t kUsage = size_t{kTableFullHomes} * 60;
  CountedValue v;
  S3FifoHandle* h = nullptr;
  ASSERT_OK(InsertWithHelper(cache_, "outside", &v, CountedHelper(), 9000, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_TRUE(h->IsStandalone());
  EXPECT_EQ(kUsage + 9000, cache_->GetUsage());
  EXPECT_GT(cache_->GetUsage(), kTableFullCapacity);
  EXPECT_EQ(nullptr, Lookup("outside"));
  EXPECT_EQ(1, cache_->GetStats().table_full_standalone);
  CountedValue dropped;
  ASSERT_OK(InsertWithHelper(cache_, "dropped", &dropped, CountedHelper(), 1,
                             nullptr));
  EXPECT_EQ(1, dropped.deletes);
  EXPECT_EQ(1, cache_->GetStats().table_full_standalone);
  EXPECT_TRUE(cache_->Release(h, true, false));
  EXPECT_EQ(1, v.deletes);
  EXPECT_EQ(kUsage, cache_->GetUsage());
  ReleaseAll(this, pins);
}

// Threads registering the same helpers in different orders, on different
// shards, agree on every helper's index: each entry reads back its own
// helper.
TEST_F(S3FifoCacheTest, ConcurrentHelperRegistration) {
  constexpr int kHelpers = 200;
  constexpr int kThreads = 8;
  std::deque<Cache::CacheItemHelper> helpers;
  for (int i = 0; i < kHelpers; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc);
  }
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 64 << 20, /*num_shard_bits*/ 3,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  std::vector<port::Thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      Random rnd(static_cast<uint32_t>(t + 1));
      for (int n = 0; n < 2000; ++n) {
        const int i = static_cast<int>(rnd.Uniform(kHelpers));
        const std::string key =
            "t" + std::to_string(t) + "_" + std::to_string(n);
        Cache::Handle* h = nullptr;
        ASSERT_OK(cache->Insert(key, nullptr, &helpers[i], 1, &h));
        EXPECT_EQ(&helpers[i], cache->GetCacheItemHelper(h));
        cache->Release(h);
        Cache::Handle* found = cache->Lookup(key);
        if (found != nullptr) {
          EXPECT_EQ(&helpers[i], cache->GetCacheItemHelper(found));
          cache->Release(found);
        }
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }
  EXPECT_EQ(0, static_cast<S3FifoCache*>(cache.get())
                   ->GetStats()
                   .helper_overflow_standalone);
}

#ifndef NDEBUG
// A thread whose probe misses a helper that another thread then registers as
// the 255th, filling the registry, still gets that helper's index (not
// kFull): seeing the registry full, it probes again.
TEST_F(S3FifoCacheTest, HelperRegisteredLastIsFoundAfterProbeMiss) {
  using s3fifo_cache::S3FifoHelperRegistry;
  constexpr size_t kMax = S3FifoHelperRegistry::kMaxHelpers;
  std::deque<Cache::CacheItemHelper> helpers;
  for (size_t i = 0; i < kMax; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc);
  }
  S3FifoHelperRegistry registry;
  for (size_t i = 0; i + 1 < kMax; ++i) {
    ASSERT_EQ(static_cast<int>(i), registry.IndexOf(&helpers[i]));
  }
  const Cache::CacheItemHelper* last = &helpers.back();
  int parked_index = -1;
  int registered_index = -1;
  // The parked thread's probe misses last; this thread then registers it.
  RunWhileParked(
      "S3FifoHelperRegistry::IndexOf:ProbeMissed",
      [&] { parked_index = registry.IndexOf(last); },
      [&] { registered_index = registry.IndexOf(last); });
  EXPECT_EQ(static_cast<int>(kMax) - 1, registered_index);
  EXPECT_EQ(kMax, registry.size());
  EXPECT_EQ(registered_index, parked_index);
}
#endif  // NDEBUG

// Left at -1, num_shard_bits keeps every shard within [kMinShardSize,
// kMaxShardSize]: up to 64 shards while shards stay at least 4 MiB, and more
// than 64 when needed to keep them at most 128 MiB, up to 4096 shards
// (kMaxDefaultShardBits).
TEST_F(S3FifoCacheTest, DefaultShardBitsKeepShardsWithinBounds) {
  constexpr uint64_t kMiB = uint64_t{1} << 20;
  constexpr uint64_t kGiB = uint64_t{1} << 30;
  EXPECT_EQ(4 * kMiB, S3FifoCache::kMinShardSize);
  EXPECT_EQ(128 * kMiB, S3FifoCache::kMaxShardSize);
  const std::vector<std::pair<uint64_t, int>> cases = {
      {0, 0},
      {kMiB, 0},
      {8 * kMiB - 1, 0},
      {8 * kMiB, 1},
      {32 * kMiB, 3},
      {256 * kMiB - 1, 5},
      {256 * kMiB, 6},
      {4 * kGiB - 1, 6},
      {4 * kGiB, 6},
      {8 * kGiB, 6},
      {8 * kGiB + 1, 7},
      {16 * kGiB, 7},
      {64 * kGiB, 9},
      {uint64_t{512} << 30, 12},
      {(uint64_t{512} << 30) + 1, 12},
      {uint64_t{64} << 40, 12},
      {std::numeric_limits<uint64_t>::max(), 12},
  };
  for (const auto& [capacity, bits] : cases) {
    if (capacity > std::numeric_limits<size_t>::max()) {
      continue;  // 32-bit
    }
    SCOPED_TRACE("capacity " + std::to_string(capacity));
    const int got =
        S3FifoCache::DefaultShardBits(static_cast<size_t>(capacity));
    EXPECT_EQ(bits, got);
    // Every shard (capacity / shards, rounded up as the cache splits it)
    // within the bounds, as far as 64 shards and kMaxDefaultShardBits allow.
    const uint64_t per_shard =
        (capacity >> got) +
        ((capacity & ((uint64_t{1} << got) - 1)) != 0 ? 1 : 0);
    if (capacity >= 2 * S3FifoCache::kMinShardSize) {
      EXPECT_GE(per_shard, S3FifoCache::kMinShardSize);
    }
    if (got < S3FifoCache::kMaxDefaultShardBits) {
      EXPECT_LE(per_shard, S3FifoCache::kMaxShardSize);
    }
  }
}

// MakeSharedCache shards by DefaultShardBits when num_shard_bits is -1, and
// an explicit num_shard_bits wins, even past either bound.
TEST_F(S3FifoCacheTest, MakeSharedCacheUsesDefaultShardBits) {
  constexpr size_t kMiB = size_t{1} << 20;
  auto shard_bits = [](size_t capacity, int num_shard_bits) {
    S3FifoCacheOptions opts;
    opts.capacity = capacity;
    opts.num_shard_bits = num_shard_bits;
    std::shared_ptr<Cache> cache = opts.MakeSharedCache();
    EXPECT_NE(nullptr, cache);
    return cache == nullptr
               ? -1
               : static_cast<S3FifoCache*>(cache.get())->GetNumShardBits();
  };
  EXPECT_EQ(0, shard_bits(1 * kMiB, -1));
  EXPECT_EQ(3, shard_bits(32 * kMiB, -1));
  EXPECT_EQ(6, shard_bits(256 * kMiB, -1));
  EXPECT_EQ(1, shard_bits(32 * kMiB, 1));
  EXPECT_EQ(5, shard_bits(1 * kMiB, 5));
  // 128 capped shards reserve ~341 MiB, committed up front on Windows.
#if !defined(OS_WIN)
  if (sizeof(size_t) == 8) {
    // 128 shards of 128 MiB, each reserving its capped table.
    EXPECT_EQ(7, shard_bits(size_t{16} << 30, -1));
    EXPECT_EQ(2, shard_bits(size_t{16} << 30, 2));
  }
#endif  // !OS_WIN
}

// ReportProblems, which DBImpl::DumpStats calls every stats_dump_period_sec,
// reports the current state: capacity that shards cannot use because their
// tables are full (they hold as many entries as the table allows), with a
// num_shard_bits that would avoid it or, as for these 100-byte entries, the
// note that none does; and inserts not cached since the cache was created. A
// cache with neither logs nothing.
TEST_F(S3FifoCacheTest, ReportProblemsLogsUnusableCapacityAndUncachedInserts) {
  auto log = std::make_shared<S3FifoLogRecorder>();
  // 100-byte entries: one 64 MiB shard fills its table (about 39K entries)
  // with under 4 MiB of charge.
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 64 << 20, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  // Declared before the cache, which frees its entries through them.
  std::deque<Cache::CacheItemHelper> helpers;
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 100000; ++i) {
    ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, /*charge*/ 100));
  }
  cache->ReportProblems(log);
  auto lines = log->Pop();
  ASSERT_EQ(1, lines.size());
  EXPECT_EQ(InfoLogLevel::ERROR_LEVEL, lines[0].first);
  EXPECT_NE(std::string::npos,
            lines[0].second.find("No num_shard_bits up to 19 with shards of at "
                                 "least 128 KiB avoids it (now 0)"))
      << lines[0].second;
  // The same state gets the same report again.
  cache->ReportProblems(log);
  EXPECT_EQ(lines, log->Pop());

  // Without a handle, an entry with a 256th or later distinct helper is
  // dropped: reported as not cached.
  for (int i = 0; i < 300; ++i) {
    helpers.emplace_back(CacheEntryRole::kMisc, nullptr);
    ASSERT_OK(cache->Insert("h" + std::to_string(i), nullptr, &helpers.back(),
                            /*charge*/ 1));
  }
  cache->ReportProblems(log);
  lines = log->Pop();
  ASSERT_FALSE(lines.empty());
  bool uncached = false;
  for (const auto& [level, format] : lines) {
    if (format.find("not cached") != std::string::npos) {
      uncached = true;
      EXPECT_EQ(InfoLogLevel::WARN_LEVEL, level);
    }
  }
  EXPECT_TRUE(uncached);

  // 4 KiB entries in 4 MiB: capacity, not the table, bounds the shard.
  S3FifoCacheOptions big = TestS3FifoOptions(
      /*capacity*/ 4 << 20, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> fits = big.MakeSharedCache();
  ASSERT_NE(nullptr, fits);
  for (int i = 0; i < 10000; ++i) {
    ASSERT_OK(fits->Insert("b" + std::to_string(i), nullptr,
                           &kNoopCacheItemHelper, /*charge*/ 4096));
  }
  fits->ReportProblems(log);
  EXPECT_EQ(0, log->Pop().size());
}

// ReportProblems evaluates the shards' current state on every call, so DBs
// that share one cache (each calling it from DBImpl::DumpStats) each log the
// full picture, whichever calls first.
TEST_F(S3FifoCacheTest, ReportProblemsSameForEveryCaller) {
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ 64 << 20, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 100000; ++i) {
    ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, /*charge*/ 100));
  }
  auto db_a = std::make_shared<S3FifoLogRecorder>();
  auto db_b = std::make_shared<S3FifoLogRecorder>();
  cache->ReportProblems(db_a);
  cache->ReportProblems(db_b);
  const auto lines_a = db_a->Pop();
  const auto lines_b = db_b->Pop();
  ASSERT_EQ(1, lines_a.size());
  EXPECT_EQ(lines_a, lines_b);
}

// ReportProblems recommends the fewest bits, from the current ones up, whose
// shards hold the entries needed, each table sized for its shard's share of the
// capacity (a cache built at this capacity), never more than the 19 bits
// MakeSharedCache accepts and never shards under 128 KiB, where the 2048-home
// floor's reservation (about 86 KiB) and touched memory (about 10 KiB)
// approach the shard's capacity. With no such value it returns -1.
TEST_F(S3FifoCacheTest, RecommendedShardBitsStaysWithinTheAcceptedRange) {
  constexpr uint64_t kMiB = uint64_t{1} << 20;
  constexpr uint64_t kGiB = uint64_t{1} << 30;
  // 4 KiB entries: shards of 64 MiB and more reach the table cap (39,319
  // entries); 16 GiB needs 4M entries, so 128 shards.
  EXPECT_EQ(7, S3FifoCache::RecommendedShardBits(0, 16 * kGiB, 4194305));
  EXPECT_EQ(7, S3FifoCache::RecommendedShardBits(6, 16 * kGiB, 4194305));
  // 512-byte entries in 64 MiB: 131K entries, so 4 shards of 16 MiB.
  EXPECT_EQ(2, S3FifoCache::RecommendedShardBits(0, 64 * kMiB, 131073));
  // The current bits when they suffice for a cache built at this capacity: 8
  // MiB built with 64 shards of 128 KiB (2048 homes each), raised to 12 MiB,
  // fills its tables with 150-byte entries; rebuilt at 12 MiB the same 64
  // shards reserve 3072 homes each, enough.
  EXPECT_EQ(6, S3FifoCache::RecommendedShardBits(6, 12 * kMiB, 83887));
  EXPECT_EQ(19, S3FifoCache::RecommendedShardBits(19, 64 * kGiB, 1));
  // None: 100-byte or 10-byte entries in 64 MiB. Down to 128 KiB a shard's
  // table shrinks with it (about capacity / 107 entries in total at any shard
  // count); only the floor's 64 KiB (10 bits) or 8 KiB (13 bits) shards would
  // hold them. Nor at 19 bits when 19 is too few, or with 1-byte entries.
  EXPECT_EQ(-1, S3FifoCache::RecommendedShardBits(0, 64 * kMiB, 671089));
  EXPECT_EQ(-1, S3FifoCache::RecommendedShardBits(4, 64 * kMiB, 6710887));
  EXPECT_EQ(-1, S3FifoCache::RecommendedShardBits(19, 64 * kMiB, 1));
  EXPECT_EQ(-1, S3FifoCache::RecommendedShardBits(6, kGiB, kGiB + 1));
}

// The recommendation avoids the problem it reports: rebuilt with the
// recommended num_shard_bits, the same workload leaves no capacity unused.
TEST_F(S3FifoCacheTest, RecommendedShardBitsAvoidTheReportedProblem) {
  auto log = std::make_shared<S3FifoLogRecorder>();
  constexpr size_t kCapacity = size_t{64} << 20;
  constexpr size_t kCharge = 512;
  auto fill = [](Cache* cache) {
    for (int i = 0; i < 300000; ++i) {
      ASSERT_OK(cache->Insert("k" + std::to_string(i), nullptr,
                              &kNoopCacheItemHelper, kCharge));
    }
  };
  // One 64 MiB shard holds 39,319 entries, about 20 MB of 512-byte ones.
  S3FifoCacheOptions opts = TestS3FifoOptions(kCapacity, /*num_shard_bits*/ 0,
                                              /*strict_capacity_limit*/ false,
                                              kDontChargeCacheMetadata);
  std::shared_ptr<Cache> one = opts.MakeSharedCache();
  ASSERT_NE(nullptr, one);
  fill(one.get());
  one->ReportProblems(log);
  auto lines = log->Pop();
  ASSERT_EQ(1, lines.size());
  EXPECT_NE(std::string::npos,
            lines[0].second.find("Recommend num_shard_bits=2, building at"))
      << lines[0].second;
  // Average entry 512 bytes, as ReportProblems computes it.
  opts.num_shard_bits =
      S3FifoCache::RecommendedShardBits(0, kCapacity, kCapacity / kCharge + 1);
  ASSERT_EQ(2, opts.num_shard_bits);
  std::shared_ptr<Cache> rebuilt = opts.MakeSharedCache();
  ASSERT_NE(nullptr, rebuilt);
  fill(rebuilt.get());
  rebuilt->ReportProblems(log);
  EXPECT_EQ(0, log->Pop().size());
}

// Left at -1, num_shard_bits stops at 12 bits (4096 shards), so a huge
// capacity such as SIZE_MAX ("unbounded") costs at most 4096 shards. A
// capacity whose per-shard share would wrap (capacity + shards - 1 past
// SIZE_MAX) is rejected: MakeSharedCache returns nullptr. One shard takes any
// capacity.
TEST_F(S3FifoCacheTest, MakeSharedCacheRejectsWrappingCapacity) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  ASSERT_EQ(12, S3FifoCache::DefaultShardBits(kMax));
  S3FifoCacheOptions opts;
  opts.capacity = kMax;
  opts.num_shard_bits = -1;
  EXPECT_EQ(nullptr, opts.MakeSharedCache());
  opts.num_shard_bits = 4;
  EXPECT_EQ(nullptr, opts.MakeSharedCache());
  // The largest capacity 16 shards split without wrapping.
  opts.capacity = kMax - 15;
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  EXPECT_EQ(kMax - 15, cache->GetCapacity());
  opts.capacity = kMax - 14;
  EXPECT_EQ(nullptr, opts.MakeSharedCache());
  opts.num_shard_bits = 0;
  opts.capacity = kMax;
  EXPECT_NE(nullptr, opts.MakeSharedCache());
}

// Without strict_capacity_limit, an entry larger than its whole shard,
// inserted with a handle, evicts every other unpinned entry and is admitted
// over capacity (as LRUCache does). Usage stays above capacity after its
// Release, since a Release never evicts, until the next insert evicts it.
TEST_F(S3FifoCacheTest, InsertLargerThanShardIsAdmittedOverCapacity) {
  constexpr size_t kMiB = size_t{1} << 20;
  S3FifoCacheOptions opts = TestS3FifoOptions(
      /*capacity*/ kMiB, /*num_shard_bits*/ 0,
      /*strict_capacity_limit*/ false, kDontChargeCacheMetadata);
  std::shared_ptr<Cache> cache = opts.MakeSharedCache();
  ASSERT_NE(nullptr, cache);
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(cache->Insert("s" + std::to_string(i), nullptr,
                            &kNoopCacheItemHelper, /*charge*/ 64 << 10));
  }
  Cache::Handle* big = nullptr;
  ASSERT_OK(cache->Insert("big", nullptr, &kNoopCacheItemHelper,
                          /*charge*/ 2 * kMiB, &big));
  ASSERT_NE(nullptr, big);
  EXPECT_EQ(2 * kMiB, cache->GetUsage());
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(nullptr, cache->Lookup("s" + std::to_string(i))) << i;
  }
  cache->Release(big);
  EXPECT_EQ(2 * kMiB, cache->GetUsage());
  ASSERT_OK(cache->Insert("after", nullptr, &kNoopCacheItemHelper,
                          /*charge*/ 1));
  EXPECT_EQ(1, cache->GetUsage());
}

// An insert whose own eviction empties the shard shrinks the table (step 3),
// while the slots it evicted are still held: they are retired only after the
// shard mutex is released. When those slots fill every home below the shrunk
// length, the shrink keeps one more home, so the insert still gets a slot and
// is cached, with no reclaim wait. Whether the evicted entries fill the low
// homes depends on the hash seed (about one seed in a thousand), so every
// seed below 5000 is tried, strict or not, with a handle or without.
TEST_F(S3FifoCacheTest, InsertThatEmptiesShardKeepsSlotForItself) {
  constexpr size_t kMiB = size_t{1} << 20;
  for (bool strict : {false, true}) {
    for (bool with_handle : {false, true}) {
      SCOPED_TRACE(std::string(strict ? "strict" : "not strict") +
                   (with_handle ? ", with handle" : ", without handle"));
      int not_cached = 0;
      for (uint32_t seed = 0; seed < 5000; ++seed) {
        S3FifoCacheOptions opts = TestS3FifoOptions(
            /*capacity*/ kMiB, /*num_shard_bits*/ 0, strict,
            kDontChargeCacheMetadata);
        opts.hash_seed = static_cast<int32_t>(seed);
        std::shared_ptr<Cache> cache = opts.MakeSharedCache();
        ASSERT_NE(nullptr, cache);
        for (int i = 0; i < 10; ++i) {
          ASSERT_OK(cache->Insert("s" + std::to_string(i), nullptr,
                                  &kNoopCacheItemHelper,
                                  /*charge*/ 64 << 10));
        }
        // Fits only once all ten are evicted.
        Cache::Handle* h = nullptr;
        ASSERT_OK(cache->Insert("big", nullptr, &kNoopCacheItemHelper,
                                /*charge*/ kMiB, with_handle ? &h : nullptr));
        ASSERT_EQ(with_handle, h != nullptr);
        if (h != nullptr) {
          cache->Release(h);
        }
        const S3FifoCacheShard::Stats stats =
            static_cast<S3FifoCache*>(cache.get())->GetStats();
        Cache::Handle* found = cache->Lookup("big");
        if (found == nullptr || stats.reclaim_wait_standalone != 0 ||
            stats.reclaim_wait_dropped != 0) {
          ++not_cached;
          ADD_FAILURE() << "seed " << seed << ": not cached";
        }
        if (found != nullptr) {
          cache->Release(found);
        }
        if (not_cached >= 3) {
          return;
        }
      }
    }
  }
}

// An insert whose own eviction frees the only slots a full table could give
// it (the rest held by entries erased while pinned) grows the table past the
// slots it evicted, which are retired only after the shard mutex is released:
// it is cached, with no reclaim wait, as no Lookup is in flight.
TEST_F(S3FifoCacheTest, InsertEvictingIntoHeldTableGrowsPastOwnEvictions) {
  constexpr size_t kKiB = size_t{1} << 10;
  for (bool strict : {false, true}) {
    for (bool with_handle : {false, true}) {
      SCOPED_TRACE(std::string(strict ? "strict" : "not strict") +
                   (with_handle ? ", with handle" : ", without handle"));
      S3FifoCacheOptions opts =
          TestS3FifoOptions(/*capacity*/ 1024 * kKiB, /*num_shard_bits*/ 0,
                            strict, kDontChargeCacheMetadata);
      std::shared_ptr<Cache> cache = opts.MakeSharedCache();
      ASSERT_NE(nullptr, cache);
      Cache::Handle* p1 = nullptr;
      Cache::Handle* p2 = nullptr;
      ASSERT_OK(cache->Insert("p1", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 64 * kKiB, &p1));
      ASSERT_OK(cache->Insert("p2", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 64 * kKiB, &p2));
      ASSERT_OK(cache->Insert("x", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 64 * kKiB));
      ASSERT_EQ(5, cache->GetTableAddressCount());
      // Erased while pinned: their slots stay held.
      cache->Erase("p1");
      cache->Erase("p2");
      ASSERT_OK(cache->Insert("b", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 64 * kKiB));
      ASSERT_OK(cache->Insert("c", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 64 * kKiB));
      // Every slot held: p1 and p2 (detached), x, b and c.
      ASSERT_EQ(5, cache->GetTableAddressCount());
      ASSERT_EQ(3, cache->GetOccupancyCount());
      // Fits only once x, b and c are evicted.
      Cache::Handle* h = nullptr;
      ASSERT_OK(cache->Insert("big", nullptr, &kNoopCacheItemHelper,
                              /*charge*/ 1024 * kKiB - 128 * kKiB,
                              with_handle ? &h : nullptr));
      if (h != nullptr) {
        cache->Release(h);
      }
      const S3FifoCacheShard::Stats stats =
          static_cast<S3FifoCache*>(cache.get())->GetStats();
      EXPECT_EQ(0, stats.reclaim_wait_standalone);
      EXPECT_EQ(0, stats.reclaim_wait_dropped);
      Cache::Handle* found = cache->Lookup("big");
      EXPECT_NE(nullptr, found);
      if (found != nullptr) {
        cache->Release(found);
      }
      EXPECT_EQ(6, cache->GetTableAddressCount());
      cache->Release(p1);
      cache->Release(p2);
    }
  }
}

// Resident entries pinned across an eviction rotate or go aside like
// probation ones. Once released, the ones set aside return to resident (not
// probation) and can be evicted like any other resident entry, so a burst of
// resident pins does not leave entries out of eviction's reach.
TEST_F(S3FifoCacheTest, ReleasedResidentPinsReturnToResident) {
  NewCache(/*capacity*/ 100);
  for (int i = 0; i < 100; ++i) {
    ASSERT_OK(Insert("r" + std::to_string(i)));
    HitNTimes("r" + std::to_string(i), 2);
  }
  // Promotes every r, then evicts r0 from resident.
  ASSERT_OK(Insert("x"));
  ASSERT_FALSE(InProbationForTest("r1"));
  std::vector<S3FifoHandle*> pinned;
  for (int i = 1; i < 100; ++i) {
    pinned.push_back(Lookup("r" + std::to_string(i)));
    ASSERT_NE(nullptr, pinned.back());
  }
  // Probation (x) is under its budget, so resident evicts first: its pass
  // rotates past kPinnedRotationsPerCall pinned entries and sets the rest
  // aside.
  InsertN("y", 20);
  ASSERT_GT(cache_->TEST_GetAsideSize(), 0);
  for (S3FifoHandle* h : pinned) {
    EXPECT_FALSE(cache_->Release(h, true, false));
  }
  // Evictions return the released entries from the aside list, to resident:
  // new keys then pay in probation (scan resistance), and the r entries are
  // evictable again.
  InsertN("z", 300);
  EXPECT_EQ(0, cache_->TEST_GetAsideSize());
  for (int i = 1; i < 100; ++i) {
    EXPECT_FALSE(InProbationForTest("r" + std::to_string(i))) << i;
  }
  cache_->SetCapacity(10);
  EXPECT_LE(cache_->GetUsage(), 10);
}

#ifndef NDEBUG
// Under strict_capacity_limit, an insert can be refused while nothing is
// pinned: the resident clock gives up after kMaxResidentIdlePasses passes that
// evict nothing, and an entry whose counter is c when the call starts survives
// if 4 - c hits land before its fourth visit. Here every resident entry is at
// the counter's maximum and is hit at every eviction step.
TEST_F(S3FifoCacheTest, StrictInsertRefusedWhileResidentStaysHot) {
  NewCache(/*capacity*/ 10, /*strict*/ true);
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Insert("r" + std::to_string(i)));
    HitNTimes("r" + std::to_string(i), 2);
  }
  // Promotes every r, then evicts r0 from resident.
  ASSERT_OK(Insert("x"));
  Erase("x");
  for (int i = 1; i < 10; ++i) {
    HitNTimes("r" + std::to_string(i), 3);
  }
  ASSERT_EQ(0, cache_->TEST_GetProbationSize());
  SyncPoint::GetInstance()->SetCallBack(
      "S3FifoCacheShard::EvictionVisit", [&](void*) {
        for (int i = 1; i < 10; ++i) {
          S3FifoHandle* h = Lookup("r" + std::to_string(i));
          if (h != nullptr) {
            cache_->Release(h, true, false);
          }
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  S3FifoHandle* h = nullptr;
  Status s = Insert("big", /*charge*/ 2, &h);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  EXPECT_TRUE(s.IsMemoryLimit()) << s.ToString();
  EXPECT_EQ(nullptr, h);
  EXPECT_EQ(0, cache_->GetPinnedUsage());
  // Without the hits the clock drains the counters and evicts.
  ASSERT_OK(Insert("big", /*charge*/ 2, &h));
  ASSERT_NE(nullptr, h);
  EXPECT_FALSE(cache_->Release(h, true, false));
}
#endif  // !NDEBUG

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
