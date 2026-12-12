//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "utilities/trie_index/trie.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <functional>
#include <limits>

#include "port/likely.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/math.h"

namespace ROCKSDB_NAMESPACE {
namespace trie_index {

namespace {

constexpr uint32_t kMagic = 0x54524945;  // Stored as the bytes "EIRT".
constexpr uint32_t kVersion = 2;
constexpr uint64_t kExplicitSizes = ~uint64_t{0};

// Columns. A group holds 64 values, so Get() finds a value's group with a
// shift, and the 16-byte group header costs 2 bits per value.
constexpr uint32_t kGroupBits = 6;
constexpr uint64_t kGroupSize = uint64_t{1} << kGroupBits;
constexpr size_t kColumnHeaderSize = 8;
constexpr size_t kGroupHeaderSize = 16;
constexpr size_t kColumnPadding = 8;
// A residual is extracted with one unaligned 8-byte load and a shift of up to
// 7 bits.
constexpr uint32_t kMaxColumnWidth = 56;
// A group's layout field holds its residual width in the low kWidthBits bits
// and the position of its residuals, in 8-byte words, above them.
constexpr uint32_t kWidthBits = 6;
constexpr uint32_t kWidthMask = (1u << kWidthBits) - 1;
constexpr uint64_t kMaxResidualWords = uint64_t{1} << (32 - kWidthBits);
// A linear fit keeps base and slope arithmetic within int64_t for values
// below this; larger values are stored with a zero slope.
constexpr uint64_t kMaxLinearValue = uint64_t{1} << 62;

// Side tables.
constexpr size_t kSideTableEntrySize = 16;

// Trie node header.
constexpr uint8_t kKindMask = 3;
constexpr uint8_t kKindLeaf = 0;
constexpr uint8_t kKindSparse = 1;
constexpr uint8_t kKindBitmap = 2;
constexpr uint8_t kTerminalBit = 4;
constexpr int kPointerWidthShift = 3;
constexpr uint8_t kReservedNodeBits = 0xE0;
constexpr uint8_t kLongPathMarker = 255;
constexpr size_t kBitmapBytes = 32;
// Nodes with at least this many children use a bitmap instead of a label
// list. From 32 children the 32-byte bitmap is smaller than the list (a count
// byte and the labels), and finding a child is a popcount, not a scan.
constexpr size_t kMinBitmapChildren = 32;

// Bucket entry header.
constexpr uint8_t kLongEntryMarker = 0xFF;
constexpr uint32_t kShortEntryLimit = 15;

// Header field positions.
constexpr size_t kMagicPos = 0;
constexpr size_t kVersionPos = 4;
constexpr size_t kFlagsPos = 8;
constexpr size_t kBucketSizePos = 12;
constexpr size_t kNumBlocksPos = 16;
constexpr size_t kNumSeparatorsPos = 24;
constexpr size_t kPrefixLenPos = 32;
constexpr size_t kMaxSeparatorLenPos = 36;
constexpr size_t kIdWidthPos = 40;
constexpr size_t kTrieRootPos = 44;
constexpr size_t kSizeGapPos = 48;
constexpr size_t kSectionsPos = 56;
// Indexes of the section offsets in the header.
constexpr size_t kTrieSection = 0;
constexpr size_t kBucketTableSection = 1;
constexpr size_t kBucketDataSection = 2;
constexpr size_t kOffsetTableSection = 3;
constexpr size_t kSizeTableSection = 4;
constexpr size_t kRunTableSection = 5;
constexpr size_t kTagTableSection = 6;
constexpr size_t kEnd = 7;
constexpr size_t kNumSectionOffsets = 8;
static_assert(kSectionsPos + kNumSectionOffsets * 8 == kTrieHeaderSize);

// The builder rejects oversized fields before encoding them.
uint32_t ToUint32(uint64_t value) {
  assert(value <= std::numeric_limits<uint32_t>::max());
  return static_cast<uint32_t>(value);
}

Status Corrupt(const char* what) {
  return Status::Corruption("Trie index", what);
}

// Number of bytes, 1 to 4, needed to store v, which must fit 32 bits.
uint32_t BytesFor(uint64_t v) {
  if (v <= 0xFF) {
    return 1;
  } else if (v <= 0xFFFF) {
    return 2;
  } else if (v <= 0xFFFFFF) {
    return 3;
  }
  return 4;
}

uint32_t BitsFor(uint64_t v) {
  return v == 0 ? 0 : lossless_cast<uint32_t>(FloorLog2(v) + 1);
}

uint8_t Byte(const char* p, size_t i) { return lossless_cast<uint8_t>(p[i]); }

// Label of bit `bit` of word `word` of a bitmap node.
uint8_t BitmapLabel(int word, int bit) {
  assert(word >= 0 && word < 4 && bit >= 0 && bit < 64);
  return static_cast<uint8_t>(64 * word + bit);
}

uint32_t LoadLE(const char* p, uint32_t width) {
  switch (width) {
    case 1:
      return Byte(p, 0);
    case 2:
      return DecodeFixed16(p);
    case 3:
      return DecodeFixed16(p) | (uint32_t{Byte(p, 2)} << 16);
    default:
      return DecodeFixed32(p);
  }
}

void PutLE(std::string* dst, uint64_t v, uint32_t width) {
  for (uint32_t i = 0; i < width; i++) {
    dst->push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
  }
}

// Whether p points into the bytes of s. std::less also orders pointers into
// different objects.
bool PointsInto(const char* p, const std::string& s) {
  const std::less<const char*> less;
  return !less(p, s.data()) && less(p, s.data() + s.size());
}

// Length of the common prefix of a and b, looking at most n bytes.
size_t CommonPrefix(const char* a, const char* b, size_t n) {
  size_t i = 0;
  while (i + 8 <= n) {
    uint64_t diff = DecodeFixed64(a + i) ^ DecodeFixed64(b + i);
    if (diff != 0) {
      return i + lossless_cast<size_t>(CountTrailingZeroBits(diff)) / 8;
    }
    i += 8;
  }
  while (i < n && a[i] == b[i]) {
    i++;
  }
  return i;
}

// Appends values as a column (layout in trie.h). With similar bucket and
// block sizes, bucket positions and block offsets grow at a steady rate and
// block sizes stay close to each other, so a straight line fits each group of
// 64 and leaves small residuals. For a group of n values v[0..n-1]:
// - When n >= 2, the group never decreases, v[n - 1] < kMaxLinearValue and
//   slope = (v[n - 1] - v[0]) / (n - 1) fits 32 bits, base is the smallest
//   v[j] - slope * j, so no residual is negative. base can be below 0; Get()
//   is still exact, as uint64_t arithmetic wraps.
// - Otherwise slope is 0 and base is the smallest value.
// The width is the bit length of the largest residual. Fails with
// NotSupported when a group needs more than kMaxColumnWidth bits, or its
// residuals would start at word kMaxResidualWords or later, which the 26
// bits of layout above the width cannot hold.
Status AppendColumn(const std::vector<uint64_t>& values, std::string* out) {
  const uint64_t count = values.size();
  const uint64_t num_groups = (count + kGroupSize - 1) >> kGroupBits;
  PutFixed64(out, count);
  size_t group_pos = out->size();
  const size_t residuals_pos = group_pos + num_groups * kGroupHeaderSize;
  out->resize(residuals_pos + kColumnPadding);
  uint64_t words = 0;
  for (uint64_t g = 0; g < num_groups; g++) {
    const uint64_t lo = g << kGroupBits;
    const uint64_t n = std::min(count - lo, kGroupSize);
    const uint64_t* v = values.data() + lo;
    bool linear = n > 1 && v[n - 1] < kMaxLinearValue;
    for (uint64_t j = 1; linear && j < n; j++) {
      linear = v[j] >= v[j - 1];
    }
    uint64_t slope = linear ? (v[n - 1] - v[0]) / (n - 1) : 0;
    uint64_t base = v[0];
    if (linear && slope <= std::numeric_limits<uint32_t>::max()) {
      // v[j] - slope * j can be negative, but stays within int64_t.
      int64_t min_offset = std::numeric_limits<int64_t>::max();
      for (uint64_t j = 0; j < n; j++) {
        min_offset =
            std::min(min_offset, lossless_cast<int64_t>(v[j]) -
                                     lossless_cast<int64_t>(slope * j));
      }
      base = lossless_cast<uint64_t>(min_offset);
    } else {
      slope = 0;
      for (uint64_t j = 0; j < n; j++) {
        base = std::min(base, v[j]);
      }
    }
    // Unsigned wraparound gives the exact non-negative residuals.
    uint64_t max_residual = 0;
    for (uint64_t j = 0; j < n; j++) {
      max_residual = std::max(max_residual, v[j] - slope * j - base);
    }
    const uint32_t width = BitsFor(max_residual);
    if (width > kMaxColumnWidth) {
      return Status::NotSupported("Trie index: column value range too large");
    }
    if (words >= kMaxResidualWords) {
      return Status::NotSupported("Trie index: column too large");
    }
    char* group = &(*out)[group_pos];
    EncodeFixed64(group, base);
    // Both fit 32 bits, as checked above.
    EncodeFixed32(group + 8, ToUint32(slope));
    EncodeFixed32(group + 12, ToUint32(words << kWidthBits | width));
    group_pos += kGroupHeaderSize;
    // The zero padding after the last group keeps the 8-byte stores in
    // bounds.
    const size_t start = residuals_pos + words * 8;
    words += (n * width + 63) / 64;
    out->resize(residuals_pos + words * 8 + kColumnPadding);
    for (uint64_t j = 0; j < n && width > 0; j++) {
      const uint64_t bit = j * width;
      char* p = &(*out)[start + bit / 8];
      EncodeFixed64(
          p, DecodeFixed64(p) | ((v[j] - slope * j - base) << (bit % 8)));
    }
  }
  return Status::OK();
}

// Writes a path-compressed trie over sorted, distinct heads (the bucket heads
// without the shared prefix). A head's bucket id is its index in heads.
//
// A node covers the heads that share their first `depth` bytes. Its path is
// the common prefix of the first and last of them after those bytes. The node
// is terminal, holding the first head's bucket id, when the first head ends
// at the path. The other heads are split by their next byte, the label, and
// each label gets a child one byte deeper.
//
// Nodes are written children first, so every child pointer is a positive
// distance back from its parent, and each node uses the smallest pointer
// width, 1 to 4 bytes, that reaches its farthest child. The writer keeps its
// own stack instead of recursing, so deep tries cannot exhaust the thread's
// stack.
class TrieWriter {
 public:
  TrieWriter(const std::vector<Slice>& heads, uint32_t id_width)
      : heads_(heads), id_width_(id_width) {}

  Status Write(std::string* out, uint32_t* root) {
    std::vector<Frame> stack;
    stack.push_back(MakeFrame(0, heads_.size(), 0));
    uint64_t last_pos = 0;
    while (!stack.empty()) {
      Frame& top = stack.back();
      if (top.next < top.end) {
        const size_t d = top.path_end;
        const uint8_t label = Byte(heads_[top.next].data(), d);
        uint64_t j = top.next + 1;
        while (j < top.end && Byte(heads_[j].data(), d) == label) {
          j++;
        }
        top.labels.push_back(label);
        const uint64_t child_begin = top.next;
        top.next = j;
        // Invalidates top.
        stack.push_back(MakeFrame(child_begin, j, d + 1));
        continue;
      }
      Status s = Emit(top, out, &last_pos);
      if (!s.ok()) {
        return s;
      }
      stack.pop_back();
      if (!stack.empty()) {
        stack.back().children.push_back(last_pos);
      }
    }
    if (out->size() > std::numeric_limits<uint32_t>::max()) {
      return Status::NotSupported("Trie index: trie too large");
    }
    *root = ToUint32(last_pos);
    return Status::OK();
  }

 private:
  // Heads [begin, end), which share their first `depth` bytes.
  struct Frame {
    uint64_t begin = 0;
    uint64_t end = 0;
    size_t depth = 0;
    size_t path_end = 0;
    bool terminal = false;
    uint64_t next = 0;
    std::vector<uint8_t> labels;
    std::vector<uint64_t> children;
  };

  Frame MakeFrame(uint64_t begin, uint64_t end, size_t depth) const {
    const Slice& first = heads_[begin];
    const Slice& last = heads_[end - 1];
    Frame f;
    f.begin = begin;
    f.end = end;
    f.depth = depth;
    f.path_end =
        depth + CommonPrefix(first.data() + depth, last.data() + depth,
                             std::min(first.size(), last.size()) - depth);
    // Only the first head of a sorted range can end at the shared path.
    f.terminal = first.size() == f.path_end;
    f.next = f.terminal ? begin + 1 : begin;
    return f;
  }

  Status Emit(const Frame& f, std::string* out, uint64_t* pos) const {
    *pos = out->size();
    uint64_t max_distance = 0;
    for (uint64_t child : f.children) {
      max_distance = std::max(max_distance, *pos - child);
    }
    if (max_distance > std::numeric_limits<uint32_t>::max()) {
      return Status::NotSupported("Trie index: trie too large");
    }
    const uint32_t pointer_width = BytesFor(max_distance);
    uint8_t kind = kKindLeaf;
    if (f.labels.size() >= kMinBitmapChildren) {
      kind = kKindBitmap;
    } else if (!f.labels.empty()) {
      kind = kKindSparse;
    }
    out->push_back(
        static_cast<char>(kind | (f.terminal ? kTerminalBit : 0) |
                          ((pointer_width - 1) << kPointerWidthShift)));
    const size_t path_len = f.path_end - f.depth;
    if (path_len < kLongPathMarker) {
      out->push_back(static_cast<char>(path_len));
    } else {
      out->push_back(lossless_cast<char>(kLongPathMarker));
      PutVarint32(out, ToUint32(path_len));
    }
    out->append(heads_[f.begin].data() + f.depth, path_len);
    if (f.terminal) {
      PutLE(out, f.begin, id_width_);
    }
    if (kind == kKindSparse) {
      out->push_back(static_cast<char>(f.labels.size() - 1));
      for (uint8_t label : f.labels) {
        out->push_back(lossless_cast<char>(label));
      }
    } else if (kind == kKindBitmap) {
      uint64_t words[4] = {0, 0, 0, 0};
      for (uint8_t label : f.labels) {
        words[label / 64] |= uint64_t{1} << (label % 64);
      }
      for (uint64_t w : words) {
        PutFixed64(out, w);
      }
    }
    for (uint64_t child : f.children) {
      PutLE(out, *pos - child, pointer_width);
    }
    return Status::OK();
  }

  const std::vector<Slice>& heads_;
  const uint32_t id_width_;
};

}  // namespace

// ============================================================================
// TrieBuilder
// ============================================================================

TrieBuilder::TrieBuilder(uint32_t bucket_size) : bucket_size_(bucket_size) {}

Slice TrieBuilder::LastSeparator() const {
  const size_t num_separators = separator_ends_.size();
  if (num_separators == 0) {
    return Slice();
  }
  const size_t begin =
      num_separators > 1 ? separator_ends_[num_separators - 2] : 0;
  return Slice(separator_bytes_.data() + begin, separator_ends_.back() - begin);
}

void TrieBuilder::AddBlock(const Slice& separator,
                           const TrieBlockHandle& handle, uint64_t tag) {
  const uint64_t num_separators = separator_ends_.size();
  const int cmp = num_separators > 0 ? separator.compare(LastSeparator()) : 1;
  if (cmp > 0) {
    separator_bytes_.append(separator.data(), separator.size());
    separator_ends_.push_back(separator_bytes_.size());
  } else {
    out_of_order_ |= cmp < 0;
    // TrieIterator::ApplyTag() binary searches the tags of one separator.
    tags_ascend_ |= last_tag_ != 0 && tag > last_tag_;
    if (!runs_.empty() && runs_.back().separator_index == num_separators - 1) {
      runs_.back().extra_blocks++;
    } else {
      runs_.push_back({num_separators - 1, 1});
    }
  }
  if (tag != 0) {
    tags_.push_back({handles_.size(), tag});
  }
  last_tag_ = tag;
  handles_.push_back(handle);
}

Status TrieBuilder::Finish(std::string* output) {
  if (out_of_order_) {
    return Status::InvalidArgument("Trie index: separators out of order");
  }
  if (tags_ascend_) {
    return Status::InvalidArgument(
        "Trie index: tags of one separator out of order");
  }
  if (bucket_size_ == 0) {
    return Status::InvalidArgument("Trie index: bucket size must be > 0");
  }
  const uint64_t num_blocks = handles_.size();
  const uint64_t num_separators = separator_ends_.size();
  const uint64_t num_buckets =
      (num_separators + bucket_size_ - 1) / bucket_size_;
  if (num_buckets > uint64_t{std::numeric_limits<uint32_t>::max()} + 1) {
    return Status::NotSupported("Trie index: too many buckets");
  }
  auto separator = [&](uint64_t i) {
    const size_t begin = i > 0 ? separator_ends_[i - 1] : 0;
    return Slice(separator_bytes_.data() + begin, separator_ends_[i] - begin);
  };

  size_t prefix_len = 0;
  uint64_t max_separator_len = 0;
  if (num_separators > 0) {
    const Slice first = separator(0);
    const Slice last = separator(num_separators - 1);
    prefix_len = CommonPrefix(first.data(), last.data(),
                              std::min(first.size(), last.size()));
    for (uint64_t i = 0; i < num_separators; i++) {
      max_separator_len =
          std::max<uint64_t>(max_separator_len, separator(i).size());
    }
  }
  if (max_separator_len > std::numeric_limits<uint32_t>::max()) {
    return Status::NotSupported("Trie index: separator too long");
  }

  // Trie over the bucket heads, without the shared prefix.
  const uint32_t id_width = BytesFor(num_buckets > 0 ? num_buckets - 1 : 0);
  std::string trie;
  uint32_t trie_root = 0;
  if (num_separators > 0) {
    std::vector<Slice> heads;
    heads.reserve(num_buckets);
    for (uint64_t b = 0; b < num_buckets; b++) {
      Slice head = separator(b * bucket_size_);
      head.remove_prefix(prefix_len);
      heads.push_back(head);
    }
    Status s = TrieWriter(heads, id_width).Write(&trie, &trie_root);
    if (!s.ok()) {
      return s;
    }
  }

  // Front-coded buckets.
  std::string bucket_data;
  std::vector<uint64_t> bucket_positions;
  bucket_positions.reserve(num_buckets + 1);
  for (uint64_t b = 0; b < num_buckets; b++) {
    bucket_positions.push_back(bucket_data.size());
    const uint64_t begin = b * bucket_size_;
    const uint64_t end = std::min(num_separators, begin + bucket_size_);
    for (uint64_t i = begin + 1; i < end; i++) {
      const Slice prev = separator(i - 1);
      const Slice cur = separator(i);
      const size_t shared = CommonPrefix(prev.data(), cur.data(),
                                         std::min(prev.size(), cur.size()));
      const size_t drop = prev.size() - shared;
      const size_t add = cur.size() - shared;
      if (drop < kShortEntryLimit && add < kShortEntryLimit) {
        bucket_data.push_back(static_cast<char>((drop << 4) | add));
      } else {
        bucket_data.push_back(lossless_cast<char>(kLongEntryMarker));
        PutVarint32(&bucket_data, ToUint32(drop));
        PutVarint32(&bucket_data, ToUint32(add));
      }
      bucket_data.append(cur.data() + shared, add);
    }
  }
  bucket_positions.push_back(bucket_data.size());

  // Block offsets, with sizes derived when every gap between blocks is the
  // same.
  std::vector<uint64_t> offsets(num_blocks + 1, 0);
  bool derived = true;
  uint64_t size_gap = 0;
  for (uint64_t i = 0; i < num_blocks; i++) {
    const TrieBlockHandle& h = handles_[i];
    if (i > 0 && h.offset < offsets[i - 1]) {
      return Status::InvalidArgument("Trie index: block offsets decrease");
    }
    offsets[i] = h.offset;
    if (h.size > std::numeric_limits<uint64_t>::max() - h.offset) {
      derived = false;
      continue;
    }
    const uint64_t block_end = h.offset + h.size;
    if (i + 1 < num_blocks) {
      const uint64_t next = handles_[i + 1].offset;
      if (next < block_end) {
        derived = false;
      } else if (i == 0) {
        size_gap = next - block_end;
      } else if (next - block_end != size_gap) {
        derived = false;
      }
    } else if (derived &&
               size_gap <= std::numeric_limits<uint64_t>::max() - block_end) {
      offsets[num_blocks] = block_end + size_gap;
    } else {
      derived = false;
    }
  }
  if (!derived) {
    // Sizes are stored, so the last offset only has to keep the column
    // non-decreasing.
    offsets[num_blocks] = offsets[num_blocks - 1];
  }

  std::string out;
  out.resize(kTrieHeaderSize);
  uint64_t sections[kNumSectionOffsets] = {};
  if (num_separators > 0) {
    out.append(separator(0).data(), prefix_len);
  }
  sections[kTrieSection] = out.size();
  out.append(trie);
  sections[kBucketTableSection] = out.size();
  Status s = AppendColumn(bucket_positions, &out);
  if (!s.ok()) {
    return s;
  }
  sections[kBucketDataSection] = out.size();
  out.append(bucket_data);
  sections[kOffsetTableSection] = out.size();
  s = AppendColumn(offsets, &out);
  if (!s.ok()) {
    return s;
  }
  if (!derived) {
    sections[kSizeTableSection] = out.size();
    std::vector<uint64_t> sizes(num_blocks);
    for (uint64_t i = 0; i < num_blocks; i++) {
      sizes[i] = handles_[i].size;
    }
    s = AppendColumn(sizes, &out);
    if (!s.ok()) {
      return s;
    }
  }
  sections[kRunTableSection] = out.size();
  PutFixed64(&out, runs_.size());
  uint64_t extra_blocks = 0;
  for (const Run& run : runs_) {
    extra_blocks += run.extra_blocks;
    PutFixed64(&out, run.separator_index);
    PutFixed64(&out, extra_blocks);
  }
  sections[kTagTableSection] = out.size();
  PutFixed64(&out, tags_.size());
  for (const Tag& tag : tags_) {
    PutFixed64(&out, tag.block_index);
    PutFixed64(&out, tag.tag);
  }
  sections[kEnd] = out.size();

  char* h = out.data();
  EncodeFixed32(h + kMagicPos, kMagic);
  EncodeFixed32(h + kVersionPos, kVersion);
  EncodeFixed32(h + kFlagsPos, 0);
  EncodeFixed32(h + kBucketSizePos, bucket_size_);
  EncodeFixed64(h + kNumBlocksPos, num_blocks);
  EncodeFixed64(h + kNumSeparatorsPos, num_separators);
  EncodeFixed32(h + kPrefixLenPos, ToUint32(prefix_len));
  EncodeFixed32(h + kMaxSeparatorLenPos, ToUint32(max_separator_len));
  EncodeFixed32(h + kIdWidthPos, id_width);
  EncodeFixed32(h + kTrieRootPos, trie_root);
  EncodeFixed64(h + kSizeGapPos, derived ? size_gap : kExplicitSizes);
  for (size_t i = 0; i < kNumSectionOffsets; i++) {
    EncodeFixed64(h + kSectionsPos + 8 * i, sections[i]);
  }
  *output = std::move(out);
  return Status::OK();
}

uint64_t TrieBuilder::EntrySize(uint64_t drop, uint64_t add) {
  return add + (drop < kShortEntryLimit && add < kShortEntryLimit
                    ? 1
                    : 1 + VarintLength(drop) + VarintLength(add));
}

// Bounds the size Finish() produces, term by term. Buckets are counted from
// blocks, not distinct separators, which only overcounts.
// - Header and shared prefix: kTrieHeaderSize + max_separator_len.
// - Trie paths and labels: one byte per distinct prefix of the heads, which
//   are a subset of the separators, so at most suffix_bytes.
// - Other trie bytes: one terminal node per bucket, and every node that is
//   not terminal has at least 2 children, so fewer than 2 * num_buckets
//   nodes. Each costs at most 17 bytes besides its path: header 1, path
//   length 6 (the 255 marker and a varint32), bucket id 4, child count 1, the
//   pointer to it 4, and 1 for its share of a bitmap (32 bytes over at least
//   32 children).
// - Bucket table and bucket data: entry_bytes charges every separator, and
//   the bucket data holds every separator but the heads, so entry_bytes
//   bounds the bucket data and every position in it.
// - Offsets: a step between blocks is at most max_block_step, and the step to
//   the sentinel after the last block is a size plus a gap, so no step is
//   larger than max_block_step + max_block_size. A group of 64 offsets spans
//   at most 64 steps.
// - Sizes, stored only when irregular_gaps: at most max_block_size.
// - Side tables: two 8-byte counts, at most one run entry per duplicate and
//   one tag entry per tagged block.
// A group's residuals never exceed the range of its values, because a fitted
// slope is at most range / (n - 1). Finish() fails for residuals wider than
// kMaxColumnWidth bits, so clamping max_block_step and max_block_size to
// 2^kMaxColumnWidth keeps the products from wrapping and still bounds every
// index Finish() accepts.
uint64_t TrieBuilder::SizeBound(const SizeStats& stats, uint32_t bucket_size) {
  assert(bucket_size > 0);
  auto column = [](uint64_t count, uint64_t max_range) {
    const uint64_t num_groups = (count + kGroupSize - 1) >> kGroupBits;
    return kColumnHeaderSize + num_groups * kGroupHeaderSize +
           num_groups * 8 * BitsFor(max_range) + kColumnPadding;
  };
  const uint64_t n = stats.num_blocks;
  const uint64_t num_buckets = (n + bucket_size - 1) / bucket_size;
  const uint64_t trie = stats.suffix_bytes + 17 * 2 * num_buckets;
  constexpr uint64_t kMaxRange = uint64_t{1} << kMaxColumnWidth;
  const uint64_t max_step = std::min(stats.max_block_step, kMaxRange) +
                            std::min(stats.max_block_size, kMaxRange);
  uint64_t size = kTrieHeaderSize + stats.max_separator_len + trie +
                  column(num_buckets + 1, stats.entry_bytes) +
                  stats.entry_bytes + column(n + 1, kGroupSize * max_step) +
                  2 * 8 +
                  kSideTableEntrySize * (stats.duplicates + stats.tagged);
  if (stats.irregular_gaps) {
    size += column(n, stats.max_block_size);
  }
  return size;
}

// ============================================================================
// Trie
// ============================================================================

Status Trie::Column::Init(const char* begin, const char* end,
                          uint64_t expected_count) {
  const uint64_t avail = lossless_cast<uint64_t>(end - begin);
  if (avail < kColumnHeaderSize + kColumnPadding) {
    return Corrupt("truncated column");
  }
  count = DecodeFixed64(begin);
  if (count != expected_count) {
    return Corrupt("bad column header");
  }
  const uint64_t num_groups = (count + kGroupSize - 1) >> kGroupBits;
  if (num_groups >
      (avail - kColumnHeaderSize - kColumnPadding) / kGroupHeaderSize) {
    return Corrupt("bad column size");
  }
  groups = begin + kColumnHeaderSize;
  residuals = groups + num_groups * kGroupHeaderSize;
  // The groups' residuals must follow each other with no gaps.
  uint64_t words = 0;
  for (uint64_t g = 0; g < num_groups; g++) {
    const uint32_t layout = DecodeFixed32(groups + g * kGroupHeaderSize + 12);
    const uint32_t width = layout & kWidthMask;
    if (width > kMaxColumnWidth || layout >> kWidthBits != words) {
      return Corrupt("bad column group");
    }
    words +=
        (std::min(count - (g << kGroupBits), kGroupSize) * width + 63) / 64;
  }
  if (lossless_cast<uint64_t>(end - residuals) != words * 8 + kColumnPadding) {
    return Corrupt("bad column size");
  }
  return Status::OK();
}

uint64_t Trie::Column::Get(uint64_t i) const {
  assert(i < count);
  const char* group = groups + (i >> kGroupBits) * kGroupHeaderSize;
  const uint64_t j = i & (kGroupSize - 1);
  const uint32_t layout = DecodeFixed32(group + 12);
  const uint32_t width = layout & kWidthMask;
  // With width 0 this reads bytes that are masked away.
  const uint64_t bit = uint64_t{layout >> kWidthBits} * 64 + j * width;
  const uint64_t residual = (DecodeFixed64(residuals + bit / 8) >> (bit % 8)) &
                            ((uint64_t{1} << width) - 1);
  return DecodeFixed64(group) + uint64_t{DecodeFixed32(group + 8)} * j +
         residual;
}

// Parsed trie node.
struct TrieIterator::Node {
  const char* path = nullptr;
  const uint8_t* labels = nullptr;
  const char* bitmap = nullptr;
  const char* pointers = nullptr;
  uint32_t pos = 0;
  uint32_t path_len = 0;
  uint32_t bucket_id = 0;
  // Children of a sparse node. Parse() leaves it 0 for other kinds: a bitmap
  // node's count takes 4 popcounts that Descend() does not need, so
  // ChildCount() computes it.
  uint32_t sparse_count = 0;
  uint32_t pointer_width = 0;
  uint8_t kind = 0;
  bool terminal = false;

  // Parses the node at pos, which Init() has validated.
  void Parse(const char* trie, uint32_t node_pos, uint32_t id_width) {
    const char* p = trie + node_pos;
    const uint8_t header = Byte(p++, 0);
    pos = node_pos;
    kind = header & kKindMask;
    terminal = (header & kTerminalBit) != 0;
    pointer_width = ((header >> kPointerWidthShift) & 3) + 1;
    path_len = Byte(p++, 0);
    if (path_len == kLongPathMarker) {
      p = GetVarint32Ptr(p, p + 5, &path_len);
    }
    path = p;
    p += path_len;
    if (terminal) {
      bucket_id = LoadLE(p, id_width);
      p += id_width;
    }
    if (kind == kKindSparse) {
      sparse_count = Byte(p, 0) + 1u;
      labels = lossless_cast<const uint8_t*>(p + 1);
      p += 1 + sparse_count;
    } else {
      sparse_count = 0;
      if (kind == kKindBitmap) {
        bitmap = p;
        p += kBitmapBytes;
      }
    }
    pointers = p;
  }

  // Init() rejects a bitmap with no bits set, and only leaves have no
  // children.
  bool HasChildren() const { return kind != kKindLeaf; }
  uint32_t ChildCount() const {
    if (kind != kKindBitmap) {
      return sparse_count;
    }
    uint32_t count = 0;
    for (int i = 0; i < 4; i++) {
      count += BitsSetToOne(DecodeFixed64(bitmap + 8 * i));
    }
    return count;
  }

  uint32_t Child(uint32_t index) const {
    assert(index < ChildCount());
    return pos - LoadLE(pointers + index * pointer_width, pointer_width);
  }

  // Where label c falls among the children of a sparse or bitmap node.
  struct LabelSearch {
    // Number of child labels below c. When present, c is child rank's label.
    uint32_t rank = 0;
    bool present = false;
    // Whether some child label is below or above c, and the nearest one on
    // each side.
    bool has_below = false;
    bool has_above = false;
    uint8_t below = 0;
    uint8_t above = 0;
  };
  LabelSearch FindLabel(uint8_t c) const {
    return kind == kKindSparse ? FindSparseLabel(c) : FindBitmapLabel(c);
  }

  // A linear scan. Finish() writes a sparse node only when it has fewer than
  // kMinBitmapChildren labels.
  LabelSearch FindSparseLabel(uint8_t c) const {
    LabelSearch r;
    while (r.rank < sparse_count && labels[r.rank] < c) {
      r.rank++;
    }
    r.present = r.rank < sparse_count && labels[r.rank] == c;
    if (r.rank > 0) {
      r.has_below = true;
      r.below = labels[r.rank - 1];
    }
    const uint32_t next = r.present ? r.rank + 1 : r.rank;
    if (next < sparse_count) {
      r.has_above = true;
      r.above = labels[next];
    }
    return r;
  }

  // Bit c of the 256-bit bitmap is set when c is a label, so rank is the
  // number of set bits below bit c.
  LabelSearch FindBitmapLabel(uint8_t c) const {
    uint64_t words[4];
    for (int i = 0; i < 4; i++) {
      words[i] = DecodeFixed64(bitmap + 8 * i);
    }
    const int wi = c / 64;
    const int bi = c % 64;
    LabelSearch r;
    for (int i = 0; i < wi; i++) {
      r.rank += BitsSetToOne(words[i]);
    }
    const uint64_t lower = words[wi] & ((uint64_t{1} << bi) - 1);
    r.rank += BitsSetToOne(lower);
    r.present = ((words[wi] >> bi) & 1) != 0;
    if (lower != 0) {
      r.has_below = true;
      r.below = BitmapLabel(wi, FloorLog2(lower));
    } else {
      for (int i = wi - 1; i >= 0; i--) {
        if (words[i] != 0) {
          r.has_below = true;
          r.below = BitmapLabel(i, FloorLog2(words[i]));
          break;
        }
      }
    }
    const uint64_t higher =
        bi == 63 ? 0 : (words[wi] & ~((uint64_t{2} << bi) - 1));
    if (higher != 0) {
      r.has_above = true;
      r.above = BitmapLabel(wi, CountTrailingZeroBits(higher));
    } else {
      for (int i = wi + 1; i < 4; i++) {
        if (words[i] != 0) {
          r.has_above = true;
          r.above = BitmapLabel(i, CountTrailingZeroBits(words[i]));
          break;
        }
      }
    }
    return r;
  }

  // Labels of the first and last child.
  uint8_t FirstLabel() const {
    if (kind == kKindSparse) {
      return labels[0];
    }
    for (int i = 0; i < 4; i++) {
      const uint64_t w = DecodeFixed64(bitmap + 8 * i);
      if (w != 0) {
        return BitmapLabel(i, CountTrailingZeroBits(w));
      }
    }
    return 0;
  }
  uint8_t LastLabel() const {
    if (kind == kKindSparse) {
      return labels[sparse_count - 1];
    }
    for (int i = 3; i >= 0; i--) {
      const uint64_t w = DecodeFixed64(bitmap + 8 * i);
      if (w != 0) {
        return BitmapLabel(i, FloorLog2(w));
      }
    }
    return 0;
  }
};

Status Trie::Init(const Slice& data) {
  Status s = Parse(data);
  if (!s.ok()) {
    *this = Trie();
  }
  return s;
}

Status Trie::Parse(const Slice& data) {
  const char* p = data.data();
  // Checked before the header size, which other versions need not share.
  if (data.size() < kVersionPos + 4 || DecodeFixed32(p + kMagicPos) != kMagic) {
    return Corrupt("bad magic number");
  }
  const uint32_t version = DecodeFixed32(p + kVersionPos);
  if (version != kVersion) {
    return Status::NotSupported("Trie index: format version " +
                                std::to_string(version) +
                                " is not readable by this release, which "
                                "reads version " +
                                std::to_string(kVersion));
  }
  if (data.size() < kTrieHeaderSize) {
    return Corrupt("too short");
  }
  if (DecodeFixed32(p + kFlagsPos) != 0) {
    return Corrupt("unknown flags");
  }
  bucket_size_ = DecodeFixed32(p + kBucketSizePos);
  num_blocks_ = DecodeFixed64(p + kNumBlocksPos);
  num_separators_ = DecodeFixed64(p + kNumSeparatorsPos);
  prefix_len_ = DecodeFixed32(p + kPrefixLenPos);
  max_separator_len_ = DecodeFixed32(p + kMaxSeparatorLenPos);
  id_width_ = DecodeFixed32(p + kIdWidthPos);
  trie_root_ = DecodeFixed32(p + kTrieRootPos);
  size_gap_ = DecodeFixed64(p + kSizeGapPos);
  explicit_sizes_ = size_gap_ == kExplicitSizes;
  // Every block takes at least a quarter byte of the offset column, which
  // also keeps the arithmetic below from overflowing.
  if (bucket_size_ == 0 || num_separators_ > num_blocks_ ||
      (num_blocks_ == 0) != (num_separators_ == 0) ||
      (num_separators_ == 0 &&
       (prefix_len_ != 0 || max_separator_len_ != 0 || explicit_sizes_)) ||
      num_blocks_ / 4 > data.size() || prefix_len_ > max_separator_len_ ||
      id_width_ < 1 || id_width_ > 4) {
    return Corrupt("bad header");
  }
  num_buckets_ =
      num_separators_ == 0 ? 0 : (num_separators_ - 1) / bucket_size_ + 1;
  if (num_buckets_ > 0 && num_buckets_ - 1 >= uint64_t{1} << (8 * id_width_)) {
    return Corrupt("bucket id width too small");
  }

  uint64_t sections[kNumSectionOffsets];
  for (size_t i = 0; i < kNumSectionOffsets; i++) {
    sections[i] = DecodeFixed64(p + kSectionsPos + 8 * i);
  }
  if (sections[kTrieSection] != kTrieHeaderSize + uint64_t{prefix_len_} ||
      (sections[kSizeTableSection] != 0) != explicit_sizes_ ||
      sections[kEnd] != data.size()) {
    return Corrupt("bad section offsets");
  }
  uint64_t prev = sections[kTrieSection];
  for (size_t i = kTrieSection + 1; i < kNumSectionOffsets; i++) {
    if (i == kSizeTableSection && !explicit_sizes_) {
      continue;
    }
    if (sections[i] < prev) {
      return Corrupt("bad section offsets");
    }
    prev = sections[i];
  }

  prefix_ = p + kTrieHeaderSize;
  trie_ = p + sections[kTrieSection];
  bucket_data_ = p + sections[kBucketDataSection];
  runs_ = p + sections[kRunTableSection];
  tags_ = p + sections[kTagTableSection];

  Status s =
      bucket_table_.Init(p + sections[kBucketTableSection],
                         p + sections[kBucketDataSection], num_buckets_ + 1);
  if (!s.ok()) {
    return s;
  }
  const uint64_t trie_size =
      sections[kBucketTableSection] - sections[kTrieSection];
  const uint64_t bucket_data_size =
      sections[kOffsetTableSection] - sections[kBucketDataSection];
  // A separator is the shared prefix, a bucket head spelled by the trie and
  // suffixes from its bucket, so those bytes bound its length. A larger
  // max_separator_len is corrupt, and would loosen the length checks below and
  // in the iterator.
  if (max_separator_len_ - prefix_len_ > trie_size + bucket_data_size) {
    return Corrupt("max key length exceeds index contents");
  }
  bucket_data_size_ = bucket_data_size;
  const uint64_t offset_table_end = explicit_sizes_
                                        ? sections[kSizeTableSection]
                                        : sections[kRunTableSection];
  s = offset_table_.Init(p + sections[kOffsetTableSection],
                         p + offset_table_end, num_blocks_ + 1);
  if (!s.ok()) {
    return s;
  }
  if (explicit_sizes_) {
    s = size_table_.Init(p + sections[kSizeTableSection],
                         p + sections[kRunTableSection], num_blocks_);
    if (!s.ok()) {
      return s;
    }
  }
  s = ValidateSideTables(
      sections[kTagTableSection] - sections[kRunTableSection],
      sections[kEnd] - sections[kTagTableSection]);
  if (!s.ok()) {
    return s;
  }
  return ValidateTrie(trie_size);
}

Status Trie::ValidateSideTables(uint64_t run_table_size,
                                uint64_t tag_table_size) {
  if (run_table_size < 8 || tag_table_size < 8) {
    return Corrupt("truncated side table");
  }
  num_runs_ = DecodeFixed64(runs_);
  num_tags_ = DecodeFixed64(tags_);
  if (num_runs_ > run_table_size / kSideTableEntrySize ||
      run_table_size != 8 + num_runs_ * kSideTableEntrySize ||
      num_tags_ > tag_table_size / kSideTableEntrySize ||
      tag_table_size != 8 + num_tags_ * kSideTableEntrySize) {
    return Corrupt("bad side table size");
  }
  uint64_t prev_separator = 0;
  uint64_t prev_extra = 0;
  for (uint64_t r = 0; r < num_runs_; r++) {
    const char* e = runs_ + 8 + r * kSideTableEntrySize;
    const uint64_t separator_index = DecodeFixed64(e);
    const uint64_t extra = DecodeFixed64(e + 8);
    if (separator_index >= num_separators_ ||
        (r > 0 && separator_index <= prev_separator) || extra <= prev_extra) {
      return Corrupt("bad run table");
    }
    prev_separator = separator_index;
    prev_extra = extra;
  }
  if (prev_extra != num_blocks_ - num_separators_) {
    return Corrupt("run table does not match block count");
  }
  uint64_t prev_block = 0;
  for (uint64_t t = 0; t < num_tags_; t++) {
    const char* e = tags_ + 8 + t * kSideTableEntrySize;
    const uint64_t block = DecodeFixed64(e);
    if (block >= num_blocks_ || (t > 0 && block <= prev_block) ||
        DecodeFixed64(e + 8) == 0) {
      return Corrupt("bad tag table");
    }
    prev_block = block;
  }
  return Status::OK();
}

uint64_t Trie::SideTableLowerBound(const char* table, uint64_t count,
                                   uint64_t value) {
  uint64_t lo = 0;
  uint64_t hi = count;
  while (lo < hi) {
    const uint64_t mid = lo + (hi - lo) / 2;
    if (DecodeFixed64(table + 8 + mid * kSideTableEntrySize) < value) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

uint64_t Trie::RunSeparator(uint64_t r) const {
  assert(r < num_runs_);
  return DecodeFixed64(runs_ + 8 + r * kSideTableEntrySize);
}

uint64_t Trie::RunCumulativeExtraBlocks(uint64_t r) const {
  assert(r < num_runs_);
  return DecodeFixed64(runs_ + 16 + r * kSideTableEntrySize);
}

uint64_t Trie::TagBlock(uint64_t t) const {
  assert(t < num_tags_);
  return DecodeFixed64(tags_ + 8 + t * kSideTableEntrySize);
}

uint64_t Trie::TagValue(uint64_t t) const {
  assert(t < num_tags_);
  return DecodeFixed64(tags_ + 16 + t * kSideTableEntrySize);
}

// Walks the trie in pre-order and checks what Node::Parse(), Descend() and
// SpellHead() rely on without checking again:
// - Every node and its fields lie inside the trie section, and the paths and
//   labels on the way to a node never make a head longer than
//   max_separator_len allows.
// - Every child pointer is nonzero and at most the parent's position, so a
//   child lies before its parent, and every walk down the trie ends.
// - Terminal nodes come in pre-order with bucket ids 0, 1, 2, ..., and
//   labels ascend.
// - Every leaf is terminal, so every subtree holds a bucket id, and a subtree
//   reached from two parents would repeat its ids. So the nodes form a tree.
// - The walk fails after trie_size / 2 nodes, which bounds the work on a
//   corrupt trie. A valid trie has no more, as each node takes at least 2
//   bytes.
Status Trie::ValidateTrie(uint64_t trie_size) {
  if (num_separators_ == 0) {
    return trie_size == 0 && trie_root_ == 0 ? Status::OK()
                                             : Corrupt("unexpected trie");
  }
  if (trie_root_ >= trie_size) {
    return Corrupt("bad trie root");
  }
  const uint64_t max_head_len = max_separator_len_ - prefix_len_;
  // Pre-order walk. A valid trie spells the bucket heads in bucket order.
  struct Visit {
    uint32_t pos;
    uint64_t head_len;
  };
  std::vector<Visit> stack;
  stack.reserve(64);
  stack.push_back({trie_root_, 0});
  uint64_t next_bucket = 0;
  uint64_t visited = 0;
  while (!stack.empty()) {
    const Visit v = stack.back();
    stack.pop_back();
    // Every node takes at least two bytes.
    if (++visited > trie_size / 2) {
      return Corrupt("trie has too many nodes");
    }
    const char* p = trie_ + v.pos;
    const char* end = trie_ + trie_size;
    const uint8_t header = Byte(p++, 0);
    const uint8_t kind = header & kKindMask;
    const bool terminal = (header & kTerminalBit) != 0;
    const uint32_t pointer_width = ((header >> kPointerWidthShift) & 3) + 1;
    if ((header & kReservedNodeBits) != 0 || kind > kKindBitmap ||
        (kind == kKindLeaf && !terminal) || p >= end) {
      return Corrupt("bad trie node");
    }
    uint32_t path_len = Byte(p++, 0);
    if (path_len == kLongPathMarker) {
      p = GetVarint32Ptr(p, end, &path_len);
      if (p == nullptr) {
        return Corrupt("bad trie node");
      }
    }
    if (path_len > lossless_cast<uint64_t>(end - p) ||
        path_len > max_head_len - v.head_len) {
      return Corrupt("bad trie node path");
    }
    p += path_len;
    const uint64_t head_len = v.head_len + path_len;
    if (terminal) {
      if (lossless_cast<uint64_t>(end - p) < id_width_ ||
          LoadLE(p, id_width_) != next_bucket) {
        return Corrupt("bad trie bucket id");
      }
      next_bucket++;
      p += id_width_;
    }
    uint32_t child_count = 0;
    if (kind == kKindSparse) {
      if (p >= end) {
        return Corrupt("bad trie node");
      }
      child_count = Byte(p, 0) + 1u;
      if (child_count > lossless_cast<uint64_t>(end - p - 1)) {
        return Corrupt("bad trie node");
      }
      for (uint32_t i = 1; i < child_count; i++) {
        if (Byte(p + 1, i) <= Byte(p + 1, i - 1)) {
          return Corrupt("trie labels out of order");
        }
      }
      p += 1 + child_count;
    } else if (kind == kKindBitmap) {
      if (lossless_cast<uint64_t>(end - p) < kBitmapBytes) {
        return Corrupt("bad trie node");
      }
      for (int i = 0; i < 4; i++) {
        child_count += BitsSetToOne(DecodeFixed64(p + 8 * i));
      }
      if (child_count == 0) {
        return Corrupt("empty trie bitmap");
      }
      p += kBitmapBytes;
    }
    if (child_count > 0 && head_len >= max_head_len) {
      return Corrupt("bad trie node path");
    }
    if (uint64_t{child_count} * pointer_width >
        lossless_cast<uint64_t>(end - p)) {
      return Corrupt("bad trie node");
    }
    // Push children last first, so the first child is visited next.
    for (uint32_t i = child_count; i-- > 0;) {
      const uint32_t pointer = LoadLE(p + i * pointer_width, pointer_width);
      if (pointer == 0 || pointer > v.pos) {
        return Corrupt("bad trie pointer");
      }
      stack.push_back({v.pos - pointer, head_len + 1});
    }
  }
  if (next_bucket != num_buckets_) {
    return Corrupt("trie does not match bucket count");
  }
  return Status::OK();
}

// ============================================================================
// TrieIterator
// ============================================================================

TrieIterator::TrieIterator(const Trie* index)
    : index_(index), block_(index->num_blocks_) {
  if (index_->prefix_len_ > 0) {
    key_.assign(index_->prefix_, index_->prefix_len_);
  }
}

void TrieIterator::Invalidate() { block_ = index_->num_blocks_; }

Status TrieIterator::EnterBlock(uint64_t block) {
  const Trie& index = *index_;
  const uint64_t offset = index.offset_table_.Get(block);
  uint64_t size;
  if (index.explicit_sizes_) {
    size = index.size_table_.Get(block);
  } else {
    // Init() does not check the offsets, so a corrupt column could make the
    // size wrap around.
    const uint64_t next = index.offset_table_.Get(block + 1);
    if (UNLIKELY(next < offset || next - offset < index.size_gap_)) {
      Invalidate();
      return Corrupt("bad offset table");
    }
    size = next - offset - index.size_gap_;
  }
  block_ = block;
  handle_ = TrieBlockHandle{offset, size};
  return Status::OK();
}

// At each node, compares the node's path with target, then looks for target's
// next byte among the node's labels:
// - The child with the largest label below that byte gives a floor
//   candidate, the largest head under it, and the child with the smallest
//   label above gives a ceiling candidate, the smallest head under it.
// - A terminal node whose head is a proper prefix of target is a floor
//   candidate, and one whose head equals target is the ceiling.
// A candidate found deeper shares more bytes with target, so it replaces an
// earlier one. When target leaves the trie inside a node's path, or ends at a
// node that is not terminal, every head below that node is on one side of
// target: the smallest becomes the ceiling or the largest the floor.
void TrieIterator::Descend(const char* target, size_t target_len,
                           Candidate* floor, Candidate* ceiling) const {
  floor->spell = Spell::kNone;
  ceiling->spell = Spell::kNone;
  uint32_t pos = index_->trie_root_;
  size_t depth = 0;
  Node node;
  for (;;) {
    node.Parse(index_->trie_, pos, index_->id_width_);
    const size_t n = std::min<size_t>(node.path_len, target_len - depth);
    const size_t matched = CommonPrefix(target + depth, node.path, n);
    if (matched < n) {
      // Every head below this node is on one side of target.
      if (Byte(target, depth + matched) < Byte(node.path, matched)) {
        *ceiling = Candidate::Smallest(depth, pos);
      } else {
        *floor = Candidate::Largest(depth, pos, matched);
      }
      return;
    }
    if (n < node.path_len) {
      // Target ends inside the path: it precedes every head below.
      *ceiling = Candidate::Smallest(depth, pos);
      return;
    }
    const size_t label_depth = depth + node.path_len;
    if (node.terminal) {
      if (label_depth == target_len) {
        *ceiling = Candidate::Terminal(label_depth, pos);
        return;
      }
      *floor = Candidate::Terminal(label_depth, pos);
    } else if (label_depth == target_len) {
      *ceiling = Candidate::Smallest(depth, pos);
      return;
    }
    if (!node.HasChildren()) {
      return;
    }
    const Node::LabelSearch found = node.FindLabel(Byte(target, label_depth));
    if (found.has_below) {
      *floor = Candidate::Sibling(label_depth, node.Child(found.rank - 1),
                                  found.below, Spell::kLargest);
    }
    if (found.has_above) {
      const uint32_t next = found.present ? found.rank + 1 : found.rank;
      *ceiling = Candidate::Sibling(label_depth, node.Child(next), found.above,
                                    Spell::kSmallest);
    }
    if (!found.present) {
      return;
    }
    pos = node.Child(found.rank);
    depth = label_depth + 1;
  }
}

uint64_t TrieIterator::SpellHead(const Candidate& candidate,
                                 const char* target) {
  const size_t prefix_len = index_->prefix_len_;
  key_.resize(prefix_len);
  if (candidate.depth > 0) {
    if (candidate.spell == Spell::kTerminal) {
      key_.reserve(prefix_len + candidate.depth);
    }
    key_.append(target, candidate.depth);
  }
  Node node;
  if (candidate.spell == Spell::kTerminal) {
    node.Parse(index_->trie_, candidate.node, index_->id_width_);
    return node.bucket_id;
  }
  if (candidate.has_label) {
    key_.push_back(lossless_cast<char>(candidate.label));
  }
  uint32_t pos = candidate.node;
  for (;;) {
    node.Parse(index_->trie_, pos, index_->id_width_);
    key_.append(node.path, node.path_len);
    if (candidate.spell == Spell::kSmallest) {
      if (node.terminal) {
        return node.bucket_id;
      }
      key_.push_back(lossless_cast<char>(node.FirstLabel()));
      pos = node.Child(0);
    } else {
      if (!node.HasChildren()) {
        return node.bucket_id;
      }
      key_.push_back(lossless_cast<char>(node.LastLabel()));
      pos = node.Child(node.ChildCount() - 1);
    }
  }
}

uint64_t TrieIterator::MeasureFloor(const Candidate& floor, size_t* len) const {
  assert(floor.spell == Spell::kTerminal || floor.spell == Spell::kLargest);
  Node node;
  size_t n = floor.depth;
  if (floor.spell == Spell::kTerminal) {
    node.Parse(index_->trie_, floor.node, index_->id_width_);
    *len = n;
    return node.bucket_id;
  }
  if (floor.has_label) {
    n++;
  }
  uint32_t pos = floor.node;
  for (;;) {
    node.Parse(index_->trie_, pos, index_->id_width_);
    n += node.path_len;
    if (!node.HasChildren()) {
      *len = n;
      return node.bucket_id;
    }
    // The last child's label.
    n++;
    pos = node.Child(node.ChildCount() - 1);
  }
}

void TrieIterator::EnterBucket(uint64_t bucket) {
  bucket_ = bucket;
  separator_index_ = bucket * index_->bucket_size_;
  // Init() does not check bucket positions. Clamping keeps a corrupt one
  // inside the bucket data, where ReadEntry() bounds-checks every separator.
  const uint64_t size = index_->bucket_data_size_;
  bucket_pos_ =
      index_->bucket_data_ + std::min(index_->bucket_table_.Get(bucket), size);
  bucket_end_ = index_->bucket_data_ +
                std::min(index_->bucket_table_.Get(bucket + 1), size);
}

bool TrieIterator::EnterBucketAt(const Candidate& candidate, const char* target,
                                 uint64_t bucket) {
  if (candidate.spell == Spell::kNone ||
      SpellHead(candidate, target) != bucket) {
    Invalidate();
    return false;
  }
  EnterBucket(bucket);
  return true;
}

void TrieIterator::EnterSeparator() {
  uint64_t extra_before = 0;
  uint64_t extra = 0;
  const uint64_t num_runs = index_->num_runs_;
  if (num_runs > 0) {
    // First run at or after the current separator.
    const uint64_t lo =
        Trie::SideTableLowerBound(index_->runs_, num_runs, separator_index_);
    if (lo > 0) {
      extra_before = index_->RunCumulativeExtraBlocks(lo - 1);
    }
    if (lo < num_runs && index_->RunSeparator(lo) == separator_index_) {
      extra = index_->RunCumulativeExtraBlocks(lo) - extra_before;
    }
  }
  run_begin_ = separator_index_ + extra_before;
  run_end_ = run_begin_ + 1 + extra;
}

Status TrieIterator::ApplyTag(uint64_t tag) {
  const uint64_t num_tags = index_->num_tags_;
  if (num_tags == 0) {
    return EnterBlock(run_begin_);
  }
  // First tagged block at or after the current one.
  const uint64_t first =
      Trie::SideTableLowerBound(index_->tags_, num_tags, run_begin_);
  // A block without a tag sorts after every tag of its separator. The first
  // block is the answer for the newest version, the usual target.
  if (first == num_tags || index_->TagBlock(first) != run_begin_ ||
      tag >= index_->TagValue(first)) {
    return EnterBlock(run_begin_);
  }
  // The blocks to skip are those with a tag greater than `tag`. They come
  // first, as the tags of one separator descend, and tag entries are in block
  // order, so block run_begin_ + k has a tag exactly when entry first + k is
  // its own. Binary search for the number of blocks to skip: a Seek below
  // every version of a user key must not visit all of its blocks.
  const uint64_t run_len = run_end_ - run_begin_;
  uint64_t skip = 1;
  uint64_t end = std::min(run_len, num_tags - first);
  while (skip < end) {
    const uint64_t mid = skip + (end - skip) / 2;
    if (index_->TagBlock(first + mid) == run_begin_ + mid &&
        index_->TagValue(first + mid) > tag) {
      skip = mid + 1;
    } else {
      end = mid;
    }
  }
  if (skip < run_len) {
    return EnterBlock(run_begin_ + skip);
  }
  // Every block of this separator precedes the target.
  return NextSeparator();
}

inline bool TrieIterator::ReadEntry(size_t len, Entry* entry) {
  if (bucket_pos_ >= bucket_end_) {
    return false;
  }
  const uint8_t header = Byte(bucket_pos_++, 0);
  uint32_t drop = header >> 4;
  uint32_t add = header & 0xF;
  if (header == kLongEntryMarker) {
    const char* p = GetVarint32Ptr(bucket_pos_, bucket_end_, &drop);
    if (p != nullptr) {
      p = GetVarint32Ptr(p, bucket_end_, &add);
    }
    if (p == nullptr) {
      return false;
    }
    bucket_pos_ = p;
  }
  if (drop > len || add > lossless_cast<size_t>(bucket_end_ - bucket_pos_) ||
      add > (index_->max_separator_len_ - index_->prefix_len_) - (len - drop)) {
    return false;
  }
  entry->shared = len - drop;
  entry->suffix = bucket_pos_;
  entry->suffix_len = add;
  bucket_pos_ += add;
  separator_index_++;
  return true;
}

Status TrieIterator::DecodeNext() {
  const size_t prefix_len = index_->prefix_len_;
  Entry e;
  if (UNLIKELY(!ReadEntry(key_.size() - prefix_len, &e))) {
    return Corrupt("bad bucket entry");
  }
  key_.reserve(prefix_len + e.shared + e.suffix_len);
  key_.resize(prefix_len + e.shared);
  key_.append(e.suffix, e.suffix_len);
  return Status::OK();
}

// The previous separator is below target and matches its first `matched`
// bytes. Each new entry shares e.shared bytes with that separator.
// 1. e.shared > matched: it keeps the byte that fell below target. Skip it.
// 2. e.shared < matched: it increases a byte that matched target. Stop here.
// 3. e.shared == matched: compare the suffix with the rest of target. If it
//    is smaller, extend the match and continue.
// Only the answer needs to be written into key_. Its shared bytes come
// directly from target.
Status TrieIterator::ScanBucket(const char* target, size_t target_len,
                                size_t head_len, size_t matched, bool* found,
                                bool* equal) {
  assert(matched <= head_len && matched <= target_len);
  const uint64_t end = std::min(index_->num_separators_,
                                separator_index_ + index_->bucket_size_);
  // The current separator, which is below target, is len bytes long and
  // starts with `matched` bytes of target.
  size_t len = head_len;
  while (separator_index_ + 1 < end) {
    Entry e;
    if (UNLIKELY(!ReadEntry(len, &e))) {
      return Corrupt("bad bucket entry");
    }
    len = e.shared + e.suffix_len;
    if (e.shared > matched) {
      continue;
    }
    bool is_equal = false;
    if (e.shared == matched) {
      const size_t rest = target_len - matched;
      const size_t n = std::min(e.suffix_len, rest);
      const size_t common = CommonPrefix(e.suffix, target + matched, n);
      const bool below =
          common < n ? Byte(e.suffix, common) < Byte(target, matched + common)
                     : e.suffix_len < rest;
      if (below) {
        matched += common;
        continue;
      }
      is_equal = common == n && e.suffix_len == rest;
    }
    *found = true;
    *equal = is_equal;
    const size_t prefix_len = index_->prefix_len_;
    key_.resize(prefix_len);
    key_.reserve(prefix_len + e.shared + e.suffix_len);
    key_.append(target, e.shared);
    key_.append(e.suffix, e.suffix_len);
    return Status::OK();
  }
  *found = false;
  return Status::OK();
}

Status TrieIterator::SeekToFirst() {
  if (index_->num_separators_ == 0) {
    Invalidate();
    return Status::OK();
  }
  const Candidate first = Candidate::Smallest(0, index_->trie_root_);
  if (UNLIKELY(SpellHead(first, nullptr) != 0)) {
    Invalidate();
    return Corrupt("first bucket head not found");
  }
  EnterBucket(0);
  EnterSeparator();
  return EnterBlock(run_begin_);
}

Status TrieIterator::Seek(const Slice& target, uint64_t tag) {
  if (index_->num_separators_ == 0) {
    Invalidate();
    return Status::OK();
  }
  // The target bytes after the shared prefix, once it has been compared.
  const char* rest = target.data();
  size_t rest_len = target.size();
  // Spelling a separator overwrites key_, so copy a target that points into
  // it, such as key().
  if (UNLIKELY(PointsInto(rest, key_))) {
    scratch_.assign(rest, rest_len);
    rest = scratch_.data();
  }
  // Every separator starts with the shared prefix. If target's first bytes
  // are larger, every separator is below target. If they are smaller, or
  // equal but target is shorter than the prefix, every separator is above
  // target.
  const size_t prefix_len = index_->prefix_len_;
  if (prefix_len > 0) {
    // Checked first so that an empty target, whose data() may be null, never
    // reaches memcmp.
    if (rest_len == 0) {
      return SeekToFirst();
    }
    const int cmp =
        memcmp(rest, index_->prefix_, std::min(prefix_len, rest_len));
    if (cmp > 0) {
      Invalidate();
      return Status::OK();
    }
    if (cmp < 0 || rest_len < prefix_len) {
      return SeekToFirst();
    }
    rest += prefix_len;
    rest_len -= prefix_len;
  }
  Candidate floor;
  Candidate ceiling;
  Descend(rest, rest_len, &floor, &ceiling);
  if (ceiling.spell == Spell::kTerminal) {
    // Target is a bucket head, so the floor's bucket holds only smaller keys.
    EnterBucket(SpellHead(ceiling, rest));
    EnterSeparator();
    return ApplyTag(tag);
  }
  if (floor.spell == Spell::kNone) {
    // Every head is greater than target, so tags do not matter.
    return SeekToFirst();
  }
  // The floor's head is below target, so the answer is not the head and it
  // need not be written.
  size_t head_len;
  const uint64_t bucket = MeasureFloor(floor, &head_len);
  EnterBucket(bucket);
  bool found;
  bool equal = false;
  Status s = ScanBucket(rest, rest_len, head_len,
                        floor.depth + floor.path_matched, &found, &equal);
  if (!s.ok()) {
    Invalidate();
    return s;
  }
  if (!found) {
    if (bucket + 1 == index_->num_buckets_) {
      Invalidate();
      return Status::OK();
    }
    // The next head is greater than target, so tags do not matter.
    if (UNLIKELY(!EnterBucketAt(ceiling, rest, bucket + 1))) {
      return Corrupt("bucket head out of order");
    }
  }
  EnterSeparator();
  return equal ? ApplyTag(tag) : EnterBlock(run_begin_);
}

Status TrieIterator::NextSeparator() {
  if (separator_index_ + 1 >= index_->num_separators_) {
    Invalidate();
    return Status::OK();
  }
  const uint64_t bucket_end =
      std::min(index_->num_separators_, (bucket_ + 1) * index_->bucket_size_);
  if (separator_index_ + 1 < bucket_end) {
    Status s = DecodeNext();
    if (!s.ok()) {
      Invalidate();
      return s;
    }
  } else {
    // The next bucket's head is the smallest head after the current separator.
    const size_t prefix_len = index_->prefix_len_;
    scratch_.assign(key_.data() + prefix_len, key_.size() - prefix_len);
    scratch_.push_back('\0');
    Candidate floor;
    Candidate ceiling;
    Descend(scratch_.data(), scratch_.size(), &floor, &ceiling);
    if (UNLIKELY(!EnterBucketAt(ceiling, scratch_.data(), bucket_ + 1))) {
      return Corrupt("bucket head out of order");
    }
  }
  EnterSeparator();
  return EnterBlock(run_begin_);
}

Status TrieIterator::AdvanceTo(uint64_t separator_index) {
  while (separator_index_ < separator_index) {
    Status s = DecodeNext();
    if (!s.ok()) {
      Invalidate();
      return s;
    }
  }
  return Status::OK();
}

Status TrieIterator::EnterSeparatorFromEnd() {
  EnterSeparator();
  return EnterBlock(run_end_ - 1);
}

Status TrieIterator::SeekToLast() {
  if (index_->num_separators_ == 0) {
    Invalidate();
    return Status::OK();
  }
  const uint64_t last_bucket = index_->num_buckets_ - 1;
  const Candidate last = Candidate::Largest(0, index_->trie_root_, 0);
  if (UNLIKELY(SpellHead(last, nullptr) != last_bucket)) {
    Invalidate();
    return Corrupt("last bucket head not found");
  }
  EnterBucket(last_bucket);
  Status s = AdvanceTo(index_->num_separators_ - 1);
  return s.ok() ? EnterSeparatorFromEnd() : s;
}

Status TrieIterator::Prev() {
  if (!Valid()) {
    return Status::OK();
  }
  if (block_ > run_begin_) {
    return EnterBlock(block_ - 1);
  }
  if (separator_index_ == 0) {
    Invalidate();
    return Status::OK();
  }
  // The previous separator's bucket starts with the largest head below the
  // current separator. Front coding only decodes forward, so decode from that
  // head. A reverse walk enters each bucket once per separator in it, so keep
  // the head and its bucket's bounds rather than descend the trie and read
  // the bucket table for them every time.
  const uint64_t prev_separator = separator_index_ - 1;
  const uint64_t bucket = prev_separator / index_->bucket_size_;
  if (bucket == prev_head_bucket_) {
    // EnterBucket() without reading the bucket table again.
    key_.assign(prev_head_);
    bucket_ = bucket;
    separator_index_ = bucket * index_->bucket_size_;
    bucket_pos_ = prev_bucket_pos_;
    bucket_end_ = prev_bucket_end_;
  } else {
    const size_t prefix_len = index_->prefix_len_;
    scratch_.assign(key_.data() + prefix_len, key_.size() - prefix_len);
    Candidate floor;
    Candidate ceiling;
    Descend(scratch_.data(), scratch_.size(), &floor, &ceiling);
    if (UNLIKELY(!EnterBucketAt(floor, scratch_.data(), bucket))) {
      return Corrupt("bucket head out of order");
    }
    prev_head_.assign(key_);
    prev_head_bucket_ = bucket;
    prev_bucket_pos_ = bucket_pos_;
    prev_bucket_end_ = bucket_end_;
  }
  Status s = AdvanceTo(prev_separator);
  return s.ok() ? EnterSeparatorFromEnd() : s;
}

Status TrieIterator::Next() {
  if (!Valid()) {
    return Status::OK();
  }
  if (block_ + 1 < run_end_) {
    return EnterBlock(block_ + 1);
  }
  return NextSeparator();
}

}  // namespace trie_index
}  // namespace ROCKSDB_NAMESPACE
