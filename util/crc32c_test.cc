//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include "util/crc32c.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <string>

#ifdef ROCKSDB_PLATFORM_POSIX
#include <sys/mman.h>
#include <unistd.h>
#endif

#include "gtest/gtest.h"
#include "test_util/testharness.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/file_checksum_helper.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE::crc32c {

class CRC {};

uint32_t BitwiseReference(uint32_t crc, const char* data, size_t length) {
  uint32_t state = ~crc;
  for (size_t offset = 0; offset < length; ++offset) {
    state ^= std::bit_cast<unsigned char>(data[offset]);
    for (size_t bit = 0; bit < 8; ++bit) {
      state = (state >> 1) ^ (0x82f63b78U & (0U - (state & 1U)));
    }
  }
  return ~state;
}

TEST(CRC, FileGeneratorChunkBoundaries) {
  const int seed = test::RandomSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random random(seed);
  const std::string input = random.RandomBinaryString(65536 + 32);
  for (size_t length : {size_t{0}, size_t{1}, size_t{4095}, size_t{4096},
                        size_t{4097}, size_t{16384}, size_t{65536}}) {
    for (size_t offset = 0; offset < 8; ++offset) {
      const char* data = input.data() + offset;
      const uint32_t expected_crc = BitwiseReference(0, data, length);
      std::string expected;
      PutFixed32(&expected, EndianSwapValue(expected_crc));
      for (size_t chunk : {size_t{1}, size_t{4095}, size_t{4096}, size_t{4097},
                           size_t{8192}, size_t{65536}}) {
        FileChecksumGenCrc32c generator(FileChecksumGenContext{});
        generator.Update(data, 0);
        for (size_t position = 0; position < length;) {
          const size_t amount = std::min(chunk, length - position);
          generator.Update(data + position, amount);
          position += amount;
        }
        generator.Finalize();
        ASSERT_EQ(expected, generator.GetChecksum())
            << "length=" << length << " chunk=" << chunk;
        ASSERT_STREQ("FileChecksumCrc32c", generator.Name());
      }
    }
  }
}

TEST(CRC, VectorBoundariesAndSeeds) {
  Random random(20261022);
  std::string input(131072 + 32, '\0');
  for (char& value : input) {
    value =
        std::bit_cast<char>(static_cast<unsigned char>(random.Next() & 0xff));
  }
  const std::array<size_t, 21> lengths = {
      0,    1,    3,    4,    7,    8,    15,   16,    63,    255,   1023,
      4093, 4094, 4095, 4096, 4097, 4099, 8191, 16384, 65536, 131072};
  for (size_t length : lengths) {
    for (size_t offset = 0; offset < 32; ++offset) {
      const uint32_t seed = random.Next();
      const char* data = input.data() + offset;
      ASSERT_EQ(BitwiseReference(seed, data, length),
                Extend(seed, data, length))
          << "length=" << length << " offset=" << offset;
      const size_t split = length / 3;
      ASSERT_EQ(
          Extend(seed, data, length),
          Extend(Extend(seed, data, split), data + split, length - split));
      ASSERT_EQ(
          Value(data, length),
          Crc32cCombine(Value(data, split), Value(data + split, length - split),
                        length - split));
    }
  }
}

TEST(CRC, VectorRandomized) {
  const int seed = test::RandomSeed();
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random random(seed);
  std::string input(32768 + 32, '\0');
  for (char& value : input) {
    value =
        std::bit_cast<char>(static_cast<unsigned char>(random.Next() & 0xff));
  }
  for (size_t trial = 0; trial < 1000; ++trial) {
    const size_t length = random.Uniform(32769);
    const size_t offset = random.Uniform(32);
    const uint32_t initial_crc = random.Next();
    ASSERT_EQ(BitwiseReference(initial_crc, input.data() + offset, length),
              Extend(initial_crc, input.data() + offset, length));
  }
}

#ifdef ROCKSDB_PLATFORM_POSIX
TEST(CRC, VectorGuardPage) {
  const long page_size_result = sysconf(_SC_PAGESIZE);
  ASSERT_GT(page_size_result, 0);
  const size_t page_size = lossless_cast<size_t>(page_size_result);
  void* mapping = mmap(nullptr, 5 * page_size, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  ASSERT_NE(mapping, MAP_FAILED);
  char* const begin = std::bit_cast<char*>(mapping);
  char* const end = begin + 4 * page_size;
  ASSERT_EQ(mprotect(end, page_size, PROT_NONE), 0);
  memset(begin, 0xa5, 4 * page_size);
  const size_t maximum = std::min(size_t{8192}, 4 * page_size);
  for (size_t length = 0; length <= maximum; ++length) {
    ASSERT_EQ(BitwiseReference(0x87654321U, end - length, length),
              Extend(0x87654321U, end - length, length));
  }
  ASSERT_EQ(munmap(mapping, 5 * page_size), 0);
}
#endif

// Tests for 3-way crc32c algorithm. We need these tests because it uses
// different lookup tables than the original Fast_CRC32
const unsigned int BUFFER_SIZE = 512 * 1024 * sizeof(uint64_t);
char buffer[BUFFER_SIZE];

struct ExpectedResult {
  size_t offset;
  size_t length;
  uint32_t crc32c;
};

ExpectedResult expectedResults[] = {
    // Zero-byte input
    {0, 0, ~0U},
    // Small aligned inputs to test special cases in SIMD implementations
    {8, 1, 1543413366},
    {8, 2, 523493126},
    {8, 3, 1560427360},
    {8, 4, 3422504776},
    {8, 5, 447841138},
    {8, 6, 3910050499},
    {8, 7, 3346241981},
    // Small unaligned inputs
    {9, 1, 3855826643},
    {10, 2, 560880875},
    {11, 3, 1479707779},
    {12, 4, 2237687071},
    {13, 5, 4063855784},
    {14, 6, 2553454047},
    {15, 7, 1349220140},
    // Larger inputs to test leftover chunks at the end of aligned blocks
    {8, 8, 627613930},
    {8, 9, 2105929409},
    {8, 10, 2447068514},
    {8, 11, 863807079},
    {8, 12, 292050879},
    {8, 13, 1411837737},
    {8, 14, 2614515001},
    {8, 15, 3579076296},
    {8, 16, 2897079161},
    {8, 17, 675168386},
    // // Much larger inputs
    {0, BUFFER_SIZE, 2096790750},
    {1, BUFFER_SIZE / 2, 3854797577},

};

TEST(CRC, StandardResults) {
  // Original Fast_CRC32 tests.
  // From rfc3720 section B.4.
  char buf[32];

  memset(buf, 0, sizeof(buf));
  ASSERT_EQ(0x8a9136aaU, Value(buf, sizeof(buf)));

  memset(buf, 0xff, sizeof(buf));
  ASSERT_EQ(0x62a8ab43U, Value(buf, sizeof(buf)));

  for (int i = 0; i < 32; i++) {
    buf[i] = static_cast<char>(i);
  }
  ASSERT_EQ(0x46dd794eU, Value(buf, sizeof(buf)));

  for (int i = 0; i < 32; i++) {
    buf[i] = static_cast<char>(31 - i);
  }
  ASSERT_EQ(0x113fdb5cU, Value(buf, sizeof(buf)));

  unsigned char data[48] = {
      0x01, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x14, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00,
      0x00, 0x00, 0x00, 0x14, 0x00, 0x00, 0x00, 0x18, 0x28, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  };
  ASSERT_EQ(0xd9963a56, Value(reinterpret_cast<char*>(data), sizeof(data)));

  // 3-Way Crc32c tests ported from folly.
  // Test 1: single computation
  for (auto expected : expectedResults) {
    uint32_t result = Value(buffer + expected.offset, expected.length);
    EXPECT_EQ(~expected.crc32c, result);
  }

  // Test 2: stitching two computations
  for (auto expected : expectedResults) {
    size_t partialLength = expected.length / 2;
    uint32_t partialChecksum = Value(buffer + expected.offset, partialLength);
    uint32_t result =
        Extend(partialChecksum, buffer + expected.offset + partialLength,
               expected.length - partialLength);
    EXPECT_EQ(~expected.crc32c, result);
  }
}

TEST(CRC, Values) { ASSERT_NE(Value("a", 1), Value("foo", 3)); }

TEST(CRC, Extend) {
  ASSERT_EQ(Value("hello world", 11), Extend(Value("hello ", 6), "world", 5));
}

TEST(CRC, Mask) {
  uint32_t crc = Value("foo", 3);
  ASSERT_NE(crc, Mask(crc));
  ASSERT_NE(crc, Mask(Mask(crc)));
  ASSERT_EQ(crc, Unmask(Mask(crc)));
  ASSERT_EQ(crc, Unmask(Unmask(Mask(Mask(crc)))));
}

TEST(CRC, Crc32cCombineBasicTest) {
  uint32_t crc1 = Value("hello ", 6);
  uint32_t crc2 = Value("world", 5);
  uint32_t crc3 = Value("hello world", 11);
  uint32_t crc1_2_combine = Crc32cCombine(crc1, crc2, 5);
  ASSERT_EQ(crc3, crc1_2_combine);
}

TEST(CRC, Crc32cCombineOrderMattersTest) {
  uint32_t crc1 = Value("hello ", 6);
  uint32_t crc2 = Value("world", 5);
  uint32_t crc3 = Value("hello world", 11);
  uint32_t crc2_1_combine = Crc32cCombine(crc2, crc1, 6);
  ASSERT_NE(crc3, crc2_1_combine);
}

TEST(CRC, Crc32cCombineFullCoverTest) {
  int scale = 4 * 1024;
  Random rnd(test::RandomSeed());
  int size_1 = 1024 * 1024;
  std::string s1 = rnd.RandomBinaryString(size_1);
  uint32_t crc1 = Value(s1.data(), size_1);
  for (int i = 0; i < scale; i++) {
    int size_2 = i;
    std::string s2 = rnd.RandomBinaryString(size_2);
    uint32_t crc2 = Value(s2.data(), s2.size());
    uint32_t crc1_2 = Extend(crc1, s2.data(), s2.size());
    uint32_t crc1_2_combine = Crc32cCombine(crc1, crc2, size_2);
    ASSERT_EQ(crc1_2, crc1_2_combine);
  }
}

TEST(CRC, Crc32cCombineBigSizeTest) {
  Random rnd(test::RandomSeed());
  int size_1 = 1024 * 1024;
  std::string s1 = rnd.RandomBinaryString(size_1);
  uint32_t crc1 = Value(s1.data(), size_1);
  int size_2 = 16 * 1024 * 1024 - 1;
  std::string s2 = rnd.RandomBinaryString(size_2);
  uint32_t crc2 = Value(s2.data(), s2.size());
  uint32_t crc1_2 = Extend(crc1, s2.data(), s2.size());
  uint32_t crc1_2_combine = Crc32cCombine(crc1, crc2, size_2);
  ASSERT_EQ(crc1_2, crc1_2_combine);
}

}  // namespace ROCKSDB_NAMESPACE::crc32c

// copied from folly
const uint64_t FNV_64_HASH_START = 14695981039346656037ULL;
inline uint64_t fnv64_buf(const void* buf, size_t n,
                          uint64_t hash = FNV_64_HASH_START) {
  // forcing signed char, since other platforms can use unsigned
  const signed char* char_buf = reinterpret_cast<const signed char*>(buf);

  for (size_t i = 0; i < n; ++i) {
    hash += (hash << 1) + (hash << 4) + (hash << 5) + (hash << 7) +
            (hash << 8) + (hash << 40);
    hash ^= char_buf[i];
  }
  return hash;
}

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);

  // Populate a buffer with a deterministic pattern
  // on which to compute checksums

  const uint8_t* src = (uint8_t*)ROCKSDB_NAMESPACE::crc32c::buffer;
  uint64_t* dst = (uint64_t*)ROCKSDB_NAMESPACE::crc32c::buffer;
  const uint64_t* end =
      (const uint64_t*)(ROCKSDB_NAMESPACE::crc32c::buffer +
                        ROCKSDB_NAMESPACE::crc32c::BUFFER_SIZE);
  *dst++ = 0;
  while (dst < end) {
    ROCKSDB_NAMESPACE::EncodeFixed64(
        reinterpret_cast<char*>(dst),
        fnv64_buf((const char*)src, sizeof(uint64_t)));
    dst++;
    src += sizeof(uint64_t);
  }

  return RUN_ALL_TESTS();
}
