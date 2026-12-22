//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2012 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "util/random.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <map>
#include <numeric>
#include <random>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "test_util/testharness.h"

using ROCKSDB_NAMESPACE::Random;
using ROCKSDB_NAMESPACE::Random32;
using ROCKSDB_NAMESPACE::Random64;
using ROCKSDB_NAMESPACE::RandomShuffle;
using ROCKSDB_NAMESPACE::Xoroshiro128PlusPlus;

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

TEST(Xoroshiro128PlusPlusTest, ReferenceResults) {
  // Expected values are from the reference implementations of SplitMix64
  // seeding and xoroshiro128++ (https://prng.di.unimi.it/), ensuring the same
  // results on all platforms.
  struct Case {
    uint64_t seed;
    std::array<uint64_t, 4> expected;
  };
  const Case kCases[] = {
      {0,
       {0x6f68e1e7e2646ee1U, 0xbf971b7f454094adU, 0x48f2de556f30de38U,
        0x6ea7c59f89bbfc75U}},
      {1,
       {0x08260b0f1b52fcacU, 0x5d9320f71ce29ff1U, 0x28197699ec67f190U,
        0x593b393b9d1e5795U}},
      {42,
       {0xe88af6caef1d3c23U, 0x54a303b2a5a54931U, 0xf370812ccd646345U,
        0x345839c63f9abb35U}},
      {std::numeric_limits<uint64_t>::max(),
       {0xb897602e7938c912U, 0x92ac733c00c69e74U, 0x79077f68c57fd4f5U,
        0xc2236f3f6278b151U}},
  };
  for (const Case& c : kCases) {
    SCOPED_TRACE("seed=" + std::to_string(c.seed));
    Xoroshiro128PlusPlus gen(c.seed);
    std::array<uint64_t, 4> actual;
    for (uint64_t& v : actual) {
      v = gen.Next64();
    }
    EXPECT_EQ(actual, c.expected);

    // Next32() returns the upper half of what Next64() would return
    gen.Seed(c.seed);
    std::array<uint64_t, 4> actual32;
    for (uint64_t& v : actual32) {
      v = gen.Next32();
    }
    for (uint64_t& v : actual) {
      v >>= 32;
    }
    EXPECT_EQ(actual32, actual);
  }
}

TEST(Xoroshiro128PlusPlusTest, ReferenceUniformAndShuffleResults) {
  // Expected values are from an independent model of the algorithms, ensuring
  // the same results on all platforms, including those without a 128-bit
  // integer type.
  {
    // Rejects the first value drawn, and needs the full 128-bit product
    Random64 r(42);
    EXPECT_EQ(r.Uniform((uint64_t{1} << 63) + 1), 3049361193103959192U);
  }
  {
    Random32 r(42);
    std::array<uint32_t, 4> actual;
    for (uint32_t& v : actual) {
      v = r.Uniform(1000);
    }
    const std::array<uint32_t, 4> expected{{908, 330, 950, 204}};
    EXPECT_EQ(actual, expected);
  }
  {
    std::vector<int> actual(10);
    std::iota(actual.begin(), actual.end(), 0);
    RandomShuffle(actual.begin(), actual.end(), 42);
    const std::vector<int> expected{3, 5, 4, 6, 0, 8, 1, 7, 2, 9};
    EXPECT_EQ(actual, expected);
  }
}

// Tests for both Random32 and Random64
template <typename RandomT>
class RandomTypedTest : public testing::Test {};

template <typename RandomT>
using ResultOf = decltype(std::declval<RandomT&>().Next());

using RandomTypes = testing::Types<Random32, Random64>;
TYPED_TEST_CASE(RandomTypedTest, RandomTypes);

TYPED_TEST(RandomTypedTest, Seed) {
  using ResultT = ResultOf<TypeParam>;
  TypeParam r1(123);
  TypeParam r2(456);
  std::vector<ResultT> seq1, seq2;
  for (int i = 0; i < 10; ++i) {
    seq1.push_back(r1.Next());
    seq2.push_back(r2.Next());
  }
  EXPECT_NE(seq1, seq2);
  // Re-seeding reproduces the sequence for the new seed
  r1.Seed(456);
  std::vector<ResultT> seq3;
  for (int i = 0; i < 10; ++i) {
    seq3.push_back(r1.Next());
  }
  EXPECT_EQ(seq2, seq3);
}

TYPED_TEST(RandomTypedTest, Uniform) {
  const int average = 1000;
  // Five standard deviations (or more)
  const int max_deviation = static_cast<int>(5 * std::sqrt(average));
  for (uint32_t seed : {0, 1, 2, 37, 4096}) {
    SCOPED_TRACE("seed=" + std::to_string(seed));
    TypeParam r(seed);
    for (int range : {1, 2, 8, 12, 100}) {
      SCOPED_TRACE("range=" + std::to_string(range));
      std::vector<int> counts(range, 0);
      for (int i = 0; i < range * average; ++i) {
        ++counts.at(r.Uniform(range));
      }
      for (int count : counts) {
        EXPECT_GE(count, average - max_deviation);
        EXPECT_LE(count, average + max_deviation);
      }
    }
  }
}

TYPED_TEST(RandomTypedTest, UniformLargeRange) {
  using ResultT = ResultOf<TypeParam>;
  constexpr int kBits = std::numeric_limits<ResultT>::digits;
  TypeParam r(42);

  // Results are in range even for the largest ranges
  for (ResultT n : {std::numeric_limits<ResultT>::max(),
                    std::numeric_limits<ResultT>::max() - 1,
                    (ResultT{1} << (kBits - 1)) + 1}) {
    for (int i = 0; i < 1000; ++i) {
      ASSERT_LT(r.Uniform(n), n);
    }
  }

  // With n = 3/4 of 2^bits, mapping a full-range value to [0..n-1] by
  // multiplication alone (as in Uniformish()) would return multiples of 3
  // half of the time, rather than 1/3 of the time. Uniform() must correct
  // for that bias.
  const ResultT n = ResultT{3} << (kBits - 2);
  constexpr int kSamples = 30000;
  std::array<int, 3> counts{};
  for (int i = 0; i < kSamples; ++i) {
    ResultT v = r.Uniform(n);
    ASSERT_LT(v, n);
    ++counts[v % 3];
  }
  for (int count : counts) {
    // Expected 10000 with standard deviation ~82
    EXPECT_GE(count, kSamples / 3 - 400);
    EXPECT_LE(count, kSamples / 3 + 400);
  }
}

TYPED_TEST(RandomTypedTest, Uniformish) {
  using ResultT = ResultOf<TypeParam>;
  TypeParam r(42);
  for (ResultT n : {ResultT{1}, ResultT{7}, ResultT{1000},
                    std::numeric_limits<ResultT>::max()}) {
    for (int i = 0; i < 1000; ++i) {
      ASSERT_LT(r.Uniformish(n), n);
    }
  }
}

TYPED_TEST(RandomTypedTest, OneIn) {
  TypeParam r(42);
  const int average = 1000;
  // Five standard deviations (or more)
  const int max_deviation = static_cast<int>(5 * std::sqrt(average));
  for (int range : {1, 2, 8, 12, 100, 1234}) {
    SCOPED_TRACE("range=" + std::to_string(range));
    int count = 0;
    for (int i = 0; i < average * range; ++i) {
      if (r.OneIn(range)) {
        ++count;
      }
    }
    if (range == 1) {
      EXPECT_EQ(count, average);
    } else {
      EXPECT_GE(count, average - max_deviation);
      EXPECT_LE(count, average + max_deviation);
    }
  }
}

TYPED_TEST(RandomTypedTest, Skewed) {
  using ResultT = ResultOf<TypeParam>;
  constexpr int kBits = std::numeric_limits<ResultT>::digits;
  TypeParam r(42);
  for (int max_log : {0, 1, 5, kBits - 1}) {
    const ResultT limit = ResultT{1} << max_log;
    for (int i = 0; i < 1000; ++i) {
      ASSERT_LT(r.Skewed(max_log), limit);
    }
  }
}

TYPED_TEST(RandomTypedTest, StdDistributions) {
  using ResultT = ResultOf<TypeParam>;
  static_assert(std::is_same_v<typename TypeParam::result_type, ResultT>);
  static_assert(TypeParam::min() == 0);
  static_assert(TypeParam::max() == std::numeric_limits<ResultT>::max());

  TypeParam r(42);
  std::uniform_int_distribution<int> dist(5, 7);
  std::array<int, 3> counts{};
  for (int i = 0; i < 3000; ++i) {
    const int v = dist(r);
    ASSERT_GE(v, 5);
    ASSERT_LE(v, 7);
    ++counts[v - 5];
  }
  for (int count : counts) {
    // Expected 1000 with standard deviation ~26
    EXPECT_GE(count, 1000 - 130);
    EXPECT_LE(count, 1000 + 130);
  }
}

TEST(RandomShuffleTest, Basic) {
  std::vector<int> orig(100);
  std::iota(orig.begin(), orig.end(), 0);

  std::vector<int> a = orig;
  RandomShuffle(a.begin(), a.end(), 42);
  EXPECT_NE(a, orig);

  // Deterministic for a given seed
  std::vector<int> b = orig;
  RandomShuffle(b.begin(), b.end(), 42);
  EXPECT_EQ(a, b);

  // Different for a different seed
  std::vector<int> c = orig;
  RandomShuffle(c.begin(), c.end(), 43);
  EXPECT_NE(a, c);

  // A permutation
  std::sort(a.begin(), a.end());
  EXPECT_EQ(a, orig);

  // Empty and single-element ranges are OK
  std::vector<int> empty;
  RandomShuffle(empty.begin(), empty.end(), 42);
  EXPECT_TRUE(empty.empty());
  std::vector<int> one{7};
  RandomShuffle(one.begin(), one.end(), 42);
  EXPECT_EQ(one, std::vector<int>{7});
}

TEST(RandomShuffleTest, AllPermutationsEquallyLikely) {
  // Each of the 6 permutations of 3 elements is expected 10000 times in 60000
  // shuffles, with standard deviation ~91. (Choosing each swap position from
  // the whole range, a common mistake, makes some permutations much more
  // likely than others.)
  std::map<std::vector<int>, int> counts;
  for (uint32_t seed = 0; seed < 60000; ++seed) {
    std::vector<int> v{0, 1, 2};
    RandomShuffle(v.begin(), v.end(), seed);
    ++counts[v];
  }
  EXPECT_EQ(counts.size(), 6U);
  for (const auto& [perm, count] : counts) {
    EXPECT_GE(count, 10000 - 460);
    EXPECT_LE(count, 10000 + 460);
  }
}

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
