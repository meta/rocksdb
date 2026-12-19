//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2012 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "util/random.h"

#include <chrono>
#include <cstring>
#include <limits>
#include <set>
#include <string>
#include <vector>

#include "test_util/testharness.h"

using ROCKSDB_NAMESPACE::Random;

TEST(RandomTest, Uniform) {
  const int average = 20;
  for (uint32_t seed : {0, 1, 2, 37, 4096}) {
    Random r(seed);
    for (int range : {1, 2, 8, 12, 100}) {
      std::vector<int> counts(range, 0);

      for (int i = 0; i < range * average; ++i) {
        ++counts.at(r.Uniform(range));
      }
      int max_variance = static_cast<int>(std::sqrt(range) * 2 + 4);
      for (int i = 0; i < range; ++i) {
        EXPECT_GE(counts[i], std::max(1, average - max_variance));
        EXPECT_LE(counts[i], average + max_variance + 1);
      }
    }
  }
}

TEST(RandomTest, OneIn) {
  Random r(42);
  for (int range : {1, 2, 8, 12, 100, 1234}) {
    const int average = 100;
    int count = 0;
    for (int i = 0; i < average * range; ++i) {
      if (r.OneIn(range)) {
        ++count;
      }
    }
    if (range == 1) {
      EXPECT_EQ(count, average);
    } else {
      int max_variance = static_cast<int>(std::sqrt(average) * 1.5);
      EXPECT_GE(count, average - max_variance);
      EXPECT_LE(count, average + max_variance);
    }
  }
}

TEST(RandomTest, OneInOpt) {
  Random r(42);
  for (int range : {-12, 0, 1, 2, 8, 12, 100, 1234}) {
    const int average = 100;
    int count = 0;
    for (int i = 0; i < average * range; ++i) {
      if (r.OneInOpt(range)) {
        ++count;
      }
    }
    if (range < 1) {
      EXPECT_EQ(count, 0);
    } else if (range == 1) {
      EXPECT_EQ(count, average);
    } else {
      int max_variance = static_cast<int>(std::sqrt(average) * 1.5);
      EXPECT_GE(count, average - max_variance);
      EXPECT_LE(count, average + max_variance);
    }
  }
}

TEST(RandomTest, PercentTrue) {
  Random r(42);
  for (int pct : {-12, 0, 1, 2, 10, 50, 90, 98, 99, 100, 1234}) {
    const int samples = 10000;

    int count = 0;
    for (int i = 0; i < samples; ++i) {
      if (r.PercentTrue(pct)) {
        ++count;
      }
    }
    if (pct <= 0) {
      EXPECT_EQ(count, 0);
    } else if (pct >= 100) {
      EXPECT_EQ(count, samples);
    } else {
      int est = (count * 100 + (samples / 2)) / samples;
      EXPECT_EQ(est, pct);
    }
  }
}

namespace {
// Asserts that perm is a bijection on [0, perm.size()).
void VerifyBijection(const ROCKSDB_NAMESPACE::RandomPermutation& perm) {
  const uint64_t n = perm.size();
  std::vector<bool> seen(n, false);
  for (uint64_t i = 0; i < n; ++i) {
    uint64_t v = perm.Map(i);
    ASSERT_LT(v, n);
    ASSERT_FALSE(seen[v]) << "duplicate output " << v << " for input " << i;
    seen[v] = true;
  }
}
}  // namespace

TEST(RandomPermutationTest, BijectionEdgeSizes) {
  using ROCKSDB_NAMESPACE::RandomPermutation;
  // Sizes around powers of two exercise bit-width rounding and cycle-walking.
  for (uint64_t n : {1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 255, 256,
                     257, 1000, 1023, 1024, 1025, 65535, 65536, 65537}) {
    for (uint64_t seed : {uint64_t{0}, uint64_t{1}, uint64_t{0xdeadbeef}}) {
      SCOPED_TRACE("n=" + std::to_string(n) + " seed=" + std::to_string(seed));
      RandomPermutation perm(n, seed);
      ASSERT_EQ(perm.size(), n);
      VerifyBijection(perm);
    }
  }
}

TEST(RandomPermutationTest, BijectionRandomized) {
  using ROCKSDB_NAMESPACE::RandomPermutation;
  const uint32_t test_seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("test_seed=" + std::to_string(test_seed));
  Random rnd(test_seed);
  for (int iter = 0; iter < 20; ++iter) {
    uint64_t n = 1 + rnd.Uniform(200000);
    uint64_t seed = (uint64_t{rnd.Next()} << 32) | rnd.Next();
    SCOPED_TRACE("n=" + std::to_string(n) + " seed=" + std::to_string(seed));
    VerifyBijection(RandomPermutation(n, seed));
  }
}

TEST(RandomPermutationTest, DeterministicAndSeedDependent) {
  using ROCKSDB_NAMESPACE::RandomPermutation;
  const uint64_t n = 10000;
  RandomPermutation a(n, 42);
  RandomPermutation b(n, 42);
  RandomPermutation c(n, 43);
  uint64_t same_as_other_seed = 0;
  uint64_t fixed_points = 0;
  for (uint64_t i = 0; i < n; ++i) {
    ASSERT_EQ(a.Map(i), b.Map(i));
    same_as_other_seed += a.Map(i) == c.Map(i) ? 1 : 0;
    fixed_points += a.Map(i) == i ? 1 : 0;
  }
  // A random permutation has ~1 expected match with another independent
  // permutation and ~1 expected fixed point.
  ASSERT_LT(same_as_other_seed, 20U);
  ASSERT_LT(fixed_points, 20U);
}

TEST(RandomPermutationTest, HugeDomain) {
  using ROCKSDB_NAMESPACE::RandomPermutation;
  // Sizes far too large to materialize (the case from db_bench
  // filluniquerandom with --num=3000000000000), including the full 64-bit
  // range. Check outputs are in range and distinct over a sample.
  for (uint64_t n : {uint64_t{3000000000000}, (uint64_t{1} << 63) + 1,
                     std::numeric_limits<uint64_t>::max()}) {
    SCOPED_TRACE("n=" + std::to_string(n));
    RandomPermutation perm(n, 123);
    std::set<uint64_t> outputs;
    const uint64_t kSamples = 10000;
    for (uint64_t i = 0; i < kSamples; ++i) {
      for (uint64_t input : {i, n - 1 - i}) {
        uint64_t v = perm.Map(input);
        ASSERT_LT(v, n);
        outputs.insert(v);
      }
    }
    ASSERT_EQ(outputs.size(), 2 * kSamples);
  }
}

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
