//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once
#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <iterator>
#include <limits>
#include <random>
#include <type_traits>

#include "rocksdb/rocksdb_namespace.h"
#include "util/math128.h"

namespace ROCKSDB_NAMESPACE {

// A very simple random number generator.  Not especially good at
// generating truly random bits, but good enough for our needs in this
// package.
class Random {
 private:
  enum : uint32_t {
    M = 2147483647L  // 2^31-1
  };
  enum : uint64_t {
    A = 16807  // bits 14, 8, 7, 5, 2, 1, 0
  };

  uint32_t seed_;

  static uint32_t GoodSeed(uint32_t s) { return (s & M) != 0 ? (s & M) : 1; }

 public:
  // This is the largest value that can be returned from Next()
  enum : uint32_t { kMaxNext = M };

  explicit Random(uint32_t s) : seed_(GoodSeed(s)) {}

  void Reset(uint32_t s) { seed_ = GoodSeed(s); }

  uint32_t Next() {
    // We are computing
    //       seed_ = (seed_ * A) % M,    where M = 2^31-1
    //
    // seed_ must not be zero or M, or else all subsequent computed values
    // will be zero or M respectively.  For all other values, seed_ will end
    // up cycling through every number in [1,M-1]
    uint64_t product = seed_ * A;

    // Compute (product % M) using the fact that ((x << 31) % M) == x.
    seed_ = static_cast<uint32_t>((product >> 31) + (product & M));
    // The first reduction may overflow by 1 bit, so we may need to
    // repeat.  mod == M is not possible; using > allows the faster
    // sign-bit-based test.
    if (seed_ > M) {
      seed_ -= M;
    }
    return seed_;
  }

  uint64_t Next64() { return (uint64_t{Next()} << 32) | Next(); }

  // Returns a uniformly distributed value in the range [0..n-1]
  // REQUIRES: n > 0
  uint32_t Uniform(int n) { return Next() % n; }

  // Randomly returns true ~"1/n" of the time, and false otherwise.
  // REQUIRES: n > 0
  bool OneIn(int n) { return Uniform(n) == 0; }

  // "Optional" one-in-n, where 0 or negative always returns false
  // (may or may not consume a random value)
  bool OneInOpt(int n) { return n > 0 && OneIn(n); }

  // Returns random bool that is true for the given percentage of
  // calls on average. Zero or less is always false and 100 or more
  // is always true (may or may not consume a random value)
  bool PercentTrue(int percentage) {
    return static_cast<int>(Uniform(100)) < percentage;
  }

  // Skewed: pick "base" uniformly from range [0,max_log] and then
  // return "base" random bits.  The effect is to pick a number in the
  // range [0,2^max_log-1] with exponential bias towards smaller numbers.
  uint32_t Skewed(int max_log) { return Uniform(1 << Uniform(max_log + 1)); }

  // Returns a random string of length "len"
  std::string RandomString(int len);

  // Generates a random string of len bytes using human-readable characters
  std::string HumanReadableString(int len);

  // Generates a random binary data
  std::string RandomBinaryString(int len);

  // Returns a Random instance for use by the current thread without
  // additional locking
  static Random* GetTLSInstance();
};

// A fast pseudorandom number generator (PRNG) with good statistical quality
// and small state (16 bytes), providing both 32-bit and 64-bit results. The
// sequence of results is a deterministic function of the seed, the same on
// all platforms. Not suitable for cryptographic purposes.
//
// This implements the xoroshiro128++ 1.0 algorithm by David Blackman and
// Sebastiano Vigna, adapted from their 2019 reference implementation, which
// they dedicated to the public domain:
//   https://prng.di.unimi.it/xoroshiro128plusplus.c
// Seeding uses SplitMix64, as those authors recommend, adapted from the
// public domain reference implementation by Sebastiano Vigna:
//   https://prng.di.unimi.it/splitmix64.c
//
// Most code should use Random32 or Random64 (below), which extend this class.
class Xoroshiro128PlusPlus {
 public:
  // Any seed value is OK, and distinct seeds yield distinct sequences.
  explicit Xoroshiro128PlusPlus(uint64_t seed) { Seed(seed); }

  // Resets the generator to the same state as if newly constructed from
  // `seed`
  void Seed(uint64_t seed) {
    // xoroshiro128++ requires a state that is not all zero. The SplitMix64
    // output function is a bijection, applied here to two distinct values,
    // so at most one of the two outputs can be zero.
    s0_ = SplitMix64Next(seed);
    s1_ = SplitMix64Next(seed);
  }

  // Returns the next 64 pseudorandom bits
  uint64_t Next64() {
    const uint64_t s0 = s0_;
    uint64_t s1 = s1_;
    const uint64_t result = RotateLeft(s0 + s1, 17) + s0;

    s1 ^= s0;
    s0_ = RotateLeft(s0, 49) ^ s1 ^ (s1 << 21);
    // A compiler-only barrier, so that the compiler does not combine the two
    // state updates into one 16-byte vector store. GCC 14 at -O2 has been
    // observed to do that, which makes Next64() several times slower when the
    // next call reloads the state from memory, as for a generator accessed
    // through a pointer.
    std::atomic_signal_fence(std::memory_order_seq_cst);
    s1_ = RotateLeft(s1, 28);

    return result;
  }

  // Returns the next 32 pseudorandom bits, advancing the generator by the
  // same one step as Next64()
  uint32_t Next32() {
    // All output bits of xoroshiro128++ are of good quality; taking the upper
    // half is conventional.
    return static_cast<uint32_t>(Next64() >> 32);
  }

 private:
  static uint64_t RotateLeft(uint64_t x, int k) {
    return (x << k) | (x >> (64 - k));
  }

  // Advances a SplitMix64 `state` and returns its next output
  static uint64_t SplitMix64Next(uint64_t& state) {
    uint64_t z = (state += 0x9e3779b97f4a7c15U);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9U;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebU;
    return z ^ (z >> 31);
  }

  uint64_t s0_;
  uint64_t s1_;
};

namespace detail {

// Common implementation of Random32 and Random64, where ResultT is the type
// of values returned by Next(), Uniform(), etc.
template <typename ResultT>
class RandomImpl : public Xoroshiro128PlusPlus {
  static_assert(std::is_same_v<ResultT, uint32_t> ||
                std::is_same_v<ResultT, uint64_t>);

 public:
  explicit RandomImpl(uint64_t seed) : Xoroshiro128PlusPlus(seed) {}

  // Returns a value uniformly distributed over all ResultT values
  ResultT Next() {
    if constexpr (std::is_same_v<ResultT, uint32_t>) {
      return Next32();
    } else {
      return Next64();
    }
  }

  // Returns a uniformly distributed value in the range [0..n-1]
  // REQUIRES: n > 0
  ResultT Uniform(ResultT n) {
    assert(n > 0);
    // Lemire's "nearly divisionless" method (https://arxiv.org/abs/1805.10941)
    // maps a full-range value to [0..n-1] using the upper half of its full
    // product with n, as in FastRange, except some products are rejected
    // (and the value re-drawn) to eliminate bias. Computing the rejection
    // threshold costs a division, but that is only needed when the lower half
    // of the product is less than n, which has probability n / 2^bits.
    ResultT upper;
    ResultT lower = MultiplyFull(Next(), n, &upper);
    if (lower < n) {
      // (2^bits - n) % n == 2^bits % n
      const ResultT threshold = (ResultT{0} - n) % n;
      while (lower < threshold) {
        lower = MultiplyFull(Next(), n, &upper);
      }
    }
    return upper;
  }

  // Returns an *almost* uniformly distributed value in the range [0..n-1],
  // for when a slight bias is acceptable: the probability of each value can
  // be off from 1/n by a relative factor of up to n / 2^bits, where bits is
  // the bit width of ResultT. Slightly faster than Uniform().
  // REQUIRES: n > 0
  ResultT Uniformish(ResultT n) {
    ResultT upper;
    MultiplyFull(Next(), n, &upper);
    return upper;
  }

  // Randomly returns true ~"1/n" of the time, and false otherwise.
  // REQUIRES: n > 0
  bool OneIn(ResultT n) { return Uniform(n) == 0; }

  // Skewed: pick "base" uniformly from range [0,max_log] and then
  // return "base" random bits.  The effect is to pick a number in the
  // range [0,2^max_log-1] with exponential bias towards smaller numbers.
  ResultT Skewed(int max_log) {
    return Uniform(ResultT{1} << Uniform(max_log + 1));
  }

  // These satisfy the standard UniformRandomBitGenerator requirements, for
  // using this generator with <random> distributions such as
  // std::normal_distribution. Unlike the functions above, the results of the
  // standard distributions can differ by platform.
  using result_type = ResultT;
  static constexpr ResultT min() { return 0; }
  static constexpr ResultT max() { return std::numeric_limits<ResultT>::max(); }
  ResultT operator()() { return Next(); }

 private:
  // Returns the lower half of the full (double-width) product of a and b,
  // and saves the upper half in *upper.
  static ResultT MultiplyFull(ResultT a, ResultT b, ResultT* upper) {
    if constexpr (std::is_same_v<ResultT, uint32_t>) {
      const uint64_t product = uint64_t{a} * b;
      *upper = static_cast<uint32_t>(product >> 32);
      return static_cast<uint32_t>(product);
    } else {
      const Unsigned128 product = Multiply64to128(a, b);
      *upper = Upper64of128(product);
      return Lower64of128(product);
    }
  }
};

}  // namespace detail

// A fast, good quality pseudorandom number generator (see
// Xoroshiro128PlusPlus) where Next(), Uniform(), etc. use 32-bit values
class Random32 : public detail::RandomImpl<uint32_t> {
 public:
  explicit Random32(uint64_t seed) : RandomImpl(seed) {}

  // Returns a Random32 instance for use by the current thread without
  // additional locking
  static Random32* GetTLSInstance();
};

// Like Random32, except Next(), Uniform(), etc. use 64-bit values
class Random64 : public detail::RandomImpl<uint64_t> {
 public:
  explicit Random64(uint64_t seed) : RandomImpl(seed) {}
};

// A seeded replacement for removed std::random_shuffle. Unlike with
// std::shuffle, the resulting order for a given seed is the same on all
// platforms.
template <class RandomIt>
void RandomShuffle(RandomIt first, RandomIt last, uint32_t seed) {
  using Diff = typename std::iterator_traits<RandomIt>::difference_type;
  Random64 rng(seed);
  // Fisher-Yates shuffle
  for (Diff n = last - first; n > 1; --n) {
    const Diff i = static_cast<Diff>(rng.Uniform(static_cast<uint64_t>(n)));
    std::iter_swap(first + i, first + (n - 1));
  }
}

// A replacement for removed std::random_shuffle
template <class RandomIt>
void RandomShuffle(RandomIt first, RandomIt last) {
  RandomShuffle(first, last, std::random_device{}());
}

}  // namespace ROCKSDB_NAMESPACE
