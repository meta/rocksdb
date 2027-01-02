//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "util/hash.h"

#include <array>
#include <cassert>
#include <string>

#include "port/lang.h"
#include "util/coding.h"
#include "util/coding_lean.h"
#include "util/hash128.h"
#include "util/math.h"
#include "util/math128.h"
#include "util/xxhash.h"
#include "util/xxph3.h"

namespace ROCKSDB_NAMESPACE {

uint64_t (*kGetSliceNPHash64UnseededFnPtr)(const Slice&) = &GetSliceHash64;

uint32_t Hash(const char* data, size_t n, uint32_t seed) {
  // MurmurHash1 - fast but mediocre quality
  // https://github.com/aappleby/smhasher/wiki/MurmurHash1
  //
  const uint32_t m = 0xc6a4a793;
  const uint32_t r = 24;
  const char* limit = data + n;
  uint32_t h = static_cast<uint32_t>(seed ^ (n * m));

  // Pick up four bytes at a time
  while (data + 4 <= limit) {
    uint32_t w = DecodeFixed32(data);
    data += 4;
    h += w;
    h *= m;
    h ^= (h >> 16);
  }

  // Pick up remaining bytes
  switch (limit - data) {
    // Note: The original hash implementation used data[i] << shift, which
    // promotes the char to int and then performs the shift. If the char is
    // negative, the shift is undefined behavior in C++. The hash algorithm is
    // part of the format definition, so we cannot change it; to obtain the same
    // behavior in a legal way we just cast to uint32_t, which will do
    // sign-extension. To guarantee compatibility with architectures where chars
    // are unsigned we first cast the char to int8_t.
    case 3:
      h += static_cast<uint32_t>(static_cast<int8_t>(data[2])) << 16;
      FALLTHROUGH_INTENDED;
    case 2:
      h += static_cast<uint32_t>(static_cast<int8_t>(data[1])) << 8;
      FALLTHROUGH_INTENDED;
    case 1:
      h += static_cast<uint32_t>(static_cast<int8_t>(data[0]));
      h *= m;
      h ^= (h >> r);
      break;
  }
  return h;
}

// We are standardizing on a preview release of XXH3, because that's
// the best available at time of standardizing.
//
// In testing (mostly Intel Skylake), this hash function is much more
// thorough than Hash32 and is almost universally faster. Hash() only
// seems faster when passing runtime-sized keys of the same small size
// (less than about 24 bytes) thousands of times in a row; this seems
// to allow the branch predictor to work some magic. XXH3's speed is
// much less dependent on branch prediction.
//
// Hashing with a prefix extractor is potentially a common case of
// hashing objects of small, predictable size. We could consider
// bundling hash functions specialized for particular lengths with
// the prefix extractors.
uint64_t Hash64(const char* data, size_t n, uint64_t seed) {
  return XXPH3_64bits_withSeed(data, n, seed);
}

uint64_t Hash64(const char* data, size_t n) {
  // Same as seed = 0
  return XXPH3_64bits(data, n);
}

void GetSliceHashes64(size_t count, const Slice* const* keys,
                      uint64_t* hashes) {
  size_t offset = 0;
#if defined(ROCKSDB_RVV_XXPH3) && !defined(ROCKSDB_DISABLE_RVV_SHORT_HASH)
  while (count - offset >= 8) {
    const size_t length = keys[offset]->size();
    bool uniform = length >= 1 && length <= 16;
    for (size_t lane = 1; lane < 8 && uniform; ++lane) {
      uniform = keys[offset + lane]->size() == length;
    }
    if (!uniform) {
      hashes[offset] = GetSliceHash64(*keys[offset]);
      ++offset;
      continue;
    }
    std::array<uint64_t, 8> lower;
    std::array<uint64_t, 8> upper;
    for (size_t lane = 0; lane < 8; ++lane) {
      const char* data = keys[offset + lane]->data();
      if (length > 8) {
        lower[lane] = DecodeFixed64(data) ^ XXPH_readLE64(kSecret);
        upper[lane] =
            DecodeFixed64(data + length - 8) ^ XXPH_readLE64(kSecret + 8);
      } else if (length >= 4) {
        lower[lane] = (uint64_t{DecodeFixed32(data + length - 4)} << 32) |
                      DecodeFixed32(data);
      } else {
        const unsigned char* bytes = lossless_cast<const unsigned char*>(data);
        lower[lane] = uint64_t{bytes[0]} | (uint64_t{bytes[length >> 1]} << 8) |
                      (uint64_t{bytes[length - 1]} << 16) | (length << 24);
      }
    }
    const size_t lanes = __riscv_vsetvl_e64m4(8);
    vuint64m4_t result = __riscv_vle64_v_u64m4(lower.data(), lanes);
    if (length > 8) {
      const vuint64m4_t high = __riscv_vle64_v_u64m4(upper.data(), lanes);
      const vuint64m4_t product = __riscv_vxor_vv_u64m4(
          __riscv_vmul_vv_u64m4(result, high, lanes),
          __riscv_vmulhu_vv_u64m4(result, high, lanes), lanes);
      result = __riscv_vadd_vv_u64m4(result, high, lanes);
      result = __riscv_vadd_vv_u64m4(result, product, lanes);
      result = __riscv_vadd_vx_u64m4(result, length, lanes);
    } else if (length >= 4) {
      result = __riscv_vxor_vx_u64m4(result, XXPH_readLE64(kSecret), lanes);
      result = __riscv_vxor_vv_u64m4(
          result, __riscv_vsrl_vx_u64m4(result, 51, lanes), lanes);
      result = __riscv_vmul_vx_u64m4(result, PRIME32_1, lanes);
      result = __riscv_vadd_vx_u64m4(result, length, lanes);
      result = __riscv_vxor_vv_u64m4(
          result, __riscv_vsrl_vx_u64m4(result, 47, lanes), lanes);
      result = __riscv_vmul_vx_u64m4(result, PRIME64_2, lanes);
    } else {
      result = __riscv_vxor_vx_u64m4(result, XXPH_readLE32(kSecret), lanes);
      result = __riscv_vmul_vx_u64m4(result, PRIME64_1, lanes);
    }
    result = __riscv_vxor_vv_u64m4(
        result, __riscv_vsrl_vx_u64m4(result, 37, lanes), lanes);
    result = __riscv_vmul_vx_u64m4(result, PRIME64_3, lanes);
    result = __riscv_vxor_vv_u64m4(
        result, __riscv_vsrl_vx_u64m4(result, 32, lanes), lanes);
    __riscv_vse64_v_u64m4(hashes + offset, result, lanes);
    offset += 8;
  }
#endif
  for (; offset < count; ++offset) {
    hashes[offset] = GetSliceHash64(*keys[offset]);
  }
}

uint64_t GetSlicePartsNPHash64(const SliceParts& data, uint64_t seed) {
  // TODO(ajkr): use XXH3 streaming APIs to avoid the copy/allocation.
  size_t concat_len = 0;
  for (int i = 0; i < data.num_parts; ++i) {
    concat_len += data.parts[i].size();
  }
  std::string concat_data;
  concat_data.reserve(concat_len);
  for (int i = 0; i < data.num_parts; ++i) {
    concat_data.append(data.parts[i].data(), data.parts[i].size());
  }
  assert(concat_data.size() == concat_len);
  return NPHash64(concat_data.data(), concat_len, seed);
}

Unsigned128 Hash128(const char* data, size_t n, uint64_t seed) {
  auto h = XXH3_128bits_withSeed(data, n, seed);
  return (Unsigned128{h.high64} << 64) | (h.low64);
}

Unsigned128 Hash128(const char* data, size_t n) {
  // Same as seed = 0
  auto h = XXH3_128bits(data, n);
  return (Unsigned128{h.high64} << 64) | (h.low64);
}

void Hash2x64(const char* data, size_t n, uint64_t* high64, uint64_t* low64) {
  // Same as seed = 0
  auto h = XXH3_128bits(data, n);
  *high64 = h.high64;
  *low64 = h.low64;
}

void Hash2x64(const char* data, size_t n, uint64_t seed, uint64_t* high64,
              uint64_t* low64) {
  auto h = XXH3_128bits_withSeed(data, n, seed);
  *high64 = h.high64;
  *low64 = h.low64;
}

namespace {

inline uint64_t XXH3_avalanche(uint64_t h64) {
  h64 ^= h64 >> 37;
  h64 *= 0x165667919E3779F9U;
  h64 ^= h64 >> 32;
  return h64;
}

inline uint64_t XXH3_unavalanche(uint64_t h64) {
  h64 ^= h64 >> 32;
  h64 *= 0x8da8ee41d6df849U;  // inverse of 0x165667919E3779F9U
  h64 ^= h64 >> 37;
  return h64;
}

}  // namespace

void BijectiveHash2x64(uint64_t in_high64, uint64_t in_low64, uint64_t seed,
                       uint64_t* out_high64, uint64_t* out_low64) {
  // Adapted from XXH3_len_9to16_128b
  const uint64_t bitflipl = /*secret part*/ 0x59973f0033362349U - seed;
  const uint64_t bitfliph = /*secret part*/ 0xc202797692d63d58U + seed;
  Unsigned128 tmp128 =
      Multiply64to128(in_low64 ^ in_high64 ^ bitflipl, 0x9E3779B185EBCA87U);
  uint64_t lo = Lower64of128(tmp128);
  uint64_t hi = Upper64of128(tmp128);
  lo += 0x3c0000000000000U;  // (len - 1) << 54
  in_high64 ^= bitfliph;
  hi += in_high64 + (Lower32of64(in_high64) * uint64_t{0x85EBCA76});
  lo ^= EndianSwapValue(hi);
  tmp128 = Multiply64to128(lo, 0xC2B2AE3D27D4EB4FU);
  lo = Lower64of128(tmp128);
  hi = Upper64of128(tmp128) + (hi * 0xC2B2AE3D27D4EB4FU);
  *out_low64 = XXH3_avalanche(lo);
  *out_high64 = XXH3_avalanche(hi);
}

void BijectiveUnhash2x64(uint64_t in_high64, uint64_t in_low64, uint64_t seed,
                         uint64_t* out_high64, uint64_t* out_low64) {
  // Inverted above (also consulting XXH3_len_9to16_128b)
  const uint64_t bitflipl = /*secret part*/ 0x59973f0033362349U - seed;
  const uint64_t bitfliph = /*secret part*/ 0xc202797692d63d58U + seed;
  uint64_t lo = XXH3_unavalanche(in_low64);
  uint64_t hi = XXH3_unavalanche(in_high64);
  lo *= 0xba79078168d4baf;  // inverse of 0xC2B2AE3D27D4EB4FU
  hi -= Upper64of128(Multiply64to128(lo, 0xC2B2AE3D27D4EB4FU));
  hi *= 0xba79078168d4baf;  // inverse of 0xC2B2AE3D27D4EB4FU
  lo ^= EndianSwapValue(hi);
  lo -= 0x3c0000000000000U;
  lo *= 0x887493432badb37U;  // inverse of 0x9E3779B185EBCA87U
  hi -= Upper64of128(Multiply64to128(lo, 0x9E3779B185EBCA87U));
  uint32_t tmp32 = Lower32of64(hi) * 0xb6c92f47;  // inverse of 0x85EBCA77
  hi -= tmp32;
  hi = (hi & 0xFFFFFFFF00000000U) -
       ((tmp32 * uint64_t{0x85EBCA76}) & 0xFFFFFFFF00000000U) + tmp32;
  hi ^= bitfliph;
  lo ^= hi ^ bitflipl;
  *out_high64 = hi;
  *out_low64 = lo;
}

void BijectiveHash2x64(uint64_t in_high64, uint64_t in_low64,
                       uint64_t* out_high64, uint64_t* out_low64) {
  BijectiveHash2x64(in_high64, in_low64, /*seed*/ 0, out_high64, out_low64);
}

void BijectiveUnhash2x64(uint64_t in_high64, uint64_t in_low64,
                         uint64_t* out_high64, uint64_t* out_low64) {
  BijectiveUnhash2x64(in_high64, in_low64, /*seed*/ 0, out_high64, out_low64);
}
}  // namespace ROCKSDB_NAMESPACE
