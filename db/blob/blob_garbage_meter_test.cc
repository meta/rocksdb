//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/blob/blob_garbage_meter.h"

#include <cstddef>
#include <string>
#include <vector>

#include "db/blob/blob_constants.h"
#include "db/blob/blob_index.h"
#include "db/blob/blob_log_format.h"
#include "db/dbformat.h"
#include "db/wide/wide_column_serialization.h"
#include "rocksdb/compression_type.h"
#include "rocksdb/types.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {

namespace {

BlobIndex MakeBlobIndex(uint64_t file_number, uint64_t offset, uint64_t size) {
  std::string encoded;
  BlobIndex::EncodeBlob(&encoded, file_number, offset, size, kNoCompression);
  BlobIndex blob_index;
  EXPECT_OK(blob_index.DecodeFrom(encoded));
  return blob_index;
}

}  // namespace

TEST(BlobGarbageMeterTest, MeasureGarbage) {
  BlobGarbageMeter blob_garbage_meter;

  struct BlobDescriptor {
    std::string user_key;
    uint64_t blob_file_number;
    uint64_t offset;
    uint64_t size;
    CompressionType compression_type;
    bool has_in_flow;
    bool has_out_flow;

    uint64_t GetExpectedBytes() const {
      return size +
             BlobLogRecord::CalculateAdjustmentForRecordHeader(user_key.size());
    }
  };

  // Note: blob file 4 has the same inflow and outflow and hence no additional
  // garbage. Blob file 5 has less outflow than inflow and thus it does have
  // additional garbage. Blob file 6 is a newly written file (i.e. no inflow,
  // only outflow) and is thus not tracked by the meter.
  std::vector<BlobDescriptor> blobs{
      {"key", 4, 1234, 555, kLZ4Compression, true, true},
      {"other_key", 4, 6789, 101010, kLZ4Compression, true, true},
      {"yet_another_key", 5, 22222, 3456, kLZ4Compression, true, true},
      {"foo_key", 5, 77777, 8888, kLZ4Compression, true, true},
      {"bar_key", 5, 999999, 1212, kLZ4Compression, true, false},
      {"baz_key", 5, 1234567, 890, kLZ4Compression, true, false},
      {"new_key", 6, 7777, 9999, kNoCompression, false, true}};

  for (const auto& blob : blobs) {
    constexpr SequenceNumber seq = 123;
    const InternalKey key(blob.user_key, seq, kTypeBlobIndex);
    const Slice key_slice = key.Encode();

    std::string value;
    BlobIndex::EncodeBlob(&value, blob.blob_file_number, blob.offset, blob.size,
                          blob.compression_type);
    const Slice value_slice(value);

    if (blob.has_in_flow) {
      ASSERT_OK(blob_garbage_meter.ProcessInFlow(key_slice, value_slice));
    }
    if (blob.has_out_flow) {
      ASSERT_OK(blob_garbage_meter.ProcessOutFlow(key_slice, value_slice));
    }
  }

  const auto& flows = blob_garbage_meter.flows();
  ASSERT_EQ(flows.size(), 2);

  {
    const auto it = flows.find(4);
    ASSERT_NE(it, flows.end());

    const auto& flow = it->second;

    constexpr uint64_t expected_count = 2;
    const uint64_t expected_bytes =
        blobs[0].GetExpectedBytes() + blobs[1].GetExpectedBytes();

    const auto& in = flow.GetInFlow();
    ASSERT_EQ(in.GetCount(), expected_count);
    ASSERT_EQ(in.GetBytes(), expected_bytes);

    const auto& out = flow.GetOutFlow();
    ASSERT_EQ(out.GetCount(), expected_count);
    ASSERT_EQ(out.GetBytes(), expected_bytes);

    ASSERT_TRUE(flow.IsValid());
    ASSERT_FALSE(flow.HasGarbage());
  }

  {
    const auto it = flows.find(5);
    ASSERT_NE(it, flows.end());

    const auto& flow = it->second;

    const auto& in = flow.GetInFlow();

    constexpr uint64_t expected_in_count = 4;
    const uint64_t expected_in_bytes =
        blobs[2].GetExpectedBytes() + blobs[3].GetExpectedBytes() +
        blobs[4].GetExpectedBytes() + blobs[5].GetExpectedBytes();

    ASSERT_EQ(in.GetCount(), expected_in_count);
    ASSERT_EQ(in.GetBytes(), expected_in_bytes);

    const auto& out = flow.GetOutFlow();

    constexpr uint64_t expected_out_count = 2;
    const uint64_t expected_out_bytes =
        blobs[2].GetExpectedBytes() + blobs[3].GetExpectedBytes();

    ASSERT_EQ(out.GetCount(), expected_out_count);
    ASSERT_EQ(out.GetBytes(), expected_out_bytes);

    ASSERT_TRUE(flow.IsValid());
    ASSERT_TRUE(flow.HasGarbage());
    ASSERT_EQ(flow.GetGarbageCount(), expected_in_count - expected_out_count);
    ASSERT_EQ(flow.GetGarbageBytes(), expected_in_bytes - expected_out_bytes);
  }
}

// Compaction passes its own decode of each output BlobIndex to
// ProcessOutFlow(). The status and the flows must be the same as when the
// meter decodes the value itself.
TEST(BlobGarbageMeterTest, OutFlowWithDecodedBlobIndex) {
  std::string legacy;
  BlobIndex::EncodeBlob(&legacy, /*file_number=*/4, /*offset=*/1234,
                        /*size=*/555, kLZ4Compression);
  std::string ttl;
  BlobIndex::EncodeBlobTTL(&ttl, /*expiration=*/9876543210,
                           /*file_number=*/5, /*offset=*/100, /*size=*/200,
                           kNoCompression);
  std::string same_file;
  BlobIndex::EncodeBlob(&same_file, kCurrentFileBlobIndexFileNumber,
                        /*offset=*/10, /*size=*/20, kNoCompression);
  std::string unflattened;
  BlobIndex::EncodeUnflattenedIndirectBlob(&unflattened,
                                           {.origin_file_number = 20,
                                            .original_value_offset = 200,
                                            .stored_value_size = 60,
                                            .compression = kNoCompression,
                                            .stable_checksum = 1234,
                                            .stored_checksum = 0});
  std::string flattened;
  BlobIndex::EncodeIndirectBlob(&flattened, /*generation=*/40,
                                {.origin_file_number = 30,
                                 .original_value_offset = 300,
                                 .stored_value_size = 70,
                                 .compression = kZSTD,
                                 .stable_checksum = 5678,
                                 .stored_checksum = 8765});

  const InternalKey key("user_key", /*seq=*/123, kTypeBlobIndex);
  for (const std::string& value :
       {legacy, ttl, same_file, unflattened, flattened}) {
    BlobIndex decoded;
    ASSERT_OK(decoded.DecodeFrom(value));
    SCOPED_TRACE(decoded.DebugString(/*output_hex=*/true));

    BlobGarbageMeter self_decoded;
    BlobGarbageMeter caller_decoded;
    const Status in_status = self_decoded.ProcessInFlow(key.Encode(), value);
    ASSERT_EQ(caller_decoded.ProcessInFlow(key.Encode(), value).ToString(),
              in_status.ToString());
    const Status out_status = self_decoded.ProcessOutFlow(key.Encode(), value);
    EXPECT_EQ(
        caller_decoded.ProcessOutFlow(key.Encode(), value, &decoded).ToString(),
        out_status.ToString());

    ASSERT_EQ(caller_decoded.flows().size(), self_decoded.flows().size());
    for (const auto& [file_number, flow] : self_decoded.flows()) {
      SCOPED_TRACE("blob file " + std::to_string(file_number));
      const auto other = caller_decoded.flows().find(file_number);
      ASSERT_NE(other, caller_decoded.flows().end());
      EXPECT_EQ(other->second.GetInFlow().GetCount(),
                flow.GetInFlow().GetCount());
      EXPECT_EQ(other->second.GetInFlow().GetBytes(),
                flow.GetInFlow().GetBytes());
      EXPECT_EQ(other->second.GetOutFlow().GetCount(),
                flow.GetOutFlow().GetCount());
      EXPECT_EQ(other->second.GetOutFlow().GetBytes(),
                flow.GetOutFlow().GetBytes());
    }
  }
}

TEST(BlobGarbageMeterTest, PlainValue) {
  constexpr char user_key[] = "user_key";
  constexpr SequenceNumber seq = 123;

  const InternalKey key(user_key, seq, kTypeValue);
  const Slice key_slice = key.Encode();

  constexpr char value[] = "value";
  const Slice value_slice(value);

  BlobGarbageMeter blob_garbage_meter;

  ASSERT_OK(blob_garbage_meter.ProcessInFlow(key_slice, value_slice));
  ASSERT_OK(blob_garbage_meter.ProcessOutFlow(key_slice, value_slice));
  ASSERT_TRUE(blob_garbage_meter.flows().empty());
}

TEST(BlobGarbageMeterTest, SameFileBlobIndex) {
  constexpr char user_key[] = "user_key";
  constexpr SequenceNumber seq = 123;

  const InternalKey key(user_key, seq, kTypeBlobIndex);
  const Slice key_slice = key.Encode();

  std::string value;
  BlobIndex::EncodeBlob(&value, kCurrentFileBlobIndexFileNumber,
                        /*offset=*/123, /*size=*/456, kNoCompression);

  BlobGarbageMeter blob_garbage_meter;

  ASSERT_OK(blob_garbage_meter.ProcessInFlow(key_slice, value));
  ASSERT_OK(blob_garbage_meter.ProcessOutFlow(key_slice, value));
  ASSERT_TRUE(blob_garbage_meter.flows().empty());
}

TEST(BlobGarbageMeterTest, FlattenedIndirectBlobIndex) {
  const InternalKey key("user_key", /*seq=*/123, kTypeBlobIndex);
  std::string value;
  BlobIndex::EncodeIndirectBlob(&value, 7,
                                {.origin_file_number = 4,
                                 .original_value_offset = 123,
                                 .stored_value_size = 456,
                                 .compression = kNoCompression,
                                 .stable_checksum = 789,
                                 .stored_checksum = 0});

  BlobGarbageMeter blob_garbage_meter;
  ASSERT_OK(blob_garbage_meter.ProcessInFlow(key.Encode(), value));
  ASSERT_OK(blob_garbage_meter.ProcessOutFlow(key.Encode(), value));
  ASSERT_TRUE(blob_garbage_meter.flows().empty());
}

TEST(BlobGarbageMeterTest, CorruptInternalKey) {
  constexpr char corrupt_key[] = "i_am_corrupt";
  const Slice key_slice(corrupt_key);

  constexpr char value[] = "value";
  const Slice value_slice(value);

  BlobGarbageMeter blob_garbage_meter;

  ASSERT_NOK(blob_garbage_meter.ProcessInFlow(key_slice, value_slice));
  ASSERT_NOK(blob_garbage_meter.ProcessOutFlow(key_slice, value_slice));
}

TEST(BlobGarbageMeterTest, CorruptBlobIndex) {
  constexpr char user_key[] = "user_key";
  constexpr SequenceNumber seq = 123;

  const InternalKey key(user_key, seq, kTypeBlobIndex);
  const Slice key_slice = key.Encode();

  constexpr char value[] = "i_am_not_a_blob_index";
  const Slice value_slice(value);

  BlobGarbageMeter blob_garbage_meter;

  ASSERT_NOK(blob_garbage_meter.ProcessInFlow(key_slice, value_slice));
  ASSERT_NOK(blob_garbage_meter.ProcessOutFlow(key_slice, value_slice));
}

TEST(BlobGarbageMeterTest, InlinedTTLBlobIndex) {
  constexpr char user_key[] = "user_key";
  constexpr SequenceNumber seq = 123;

  const InternalKey key(user_key, seq, kTypeBlobIndex);
  const Slice key_slice = key.Encode();

  constexpr uint64_t expiration = 1234567890;
  constexpr char inlined_value[] = "inlined";

  std::string value;
  BlobIndex::EncodeInlinedTTL(&value, expiration, inlined_value);

  const Slice value_slice(value);

  BlobGarbageMeter blob_garbage_meter;

  ASSERT_NOK(blob_garbage_meter.ProcessInFlow(key_slice, value_slice));
  ASSERT_NOK(blob_garbage_meter.ProcessOutFlow(key_slice, value_slice));
}

TEST(BlobGarbageMeterTest, WideColumnEntity) {
  constexpr char user_key[] = "entity_key";
  constexpr SequenceNumber seq = 123;
  const InternalKey key(user_key, seq, kTypeWideColumnEntity);
  const Slice key_slice = key.Encode();

  const std::vector<std::pair<std::string, std::string>> columns = {
      {"", "default_inline"},
      {"blob_attr", "blob_inline"},
      {"ttl", "00000001"},
  };

  const BlobIndex default_blob = MakeBlobIndex(4, 123, 555);
  const BlobIndex attr_blob = MakeBlobIndex(5, 456, 777);

  std::string inflow_value;
  ASSERT_OK(WideColumnSerialization::SerializeV2(
      columns, {{0, default_blob}, {1, attr_blob}}, inflow_value));

  std::string outflow_value;
  ASSERT_OK(WideColumnSerialization::SerializeV2(columns, {{0, default_blob}},
                                                 outflow_value));

  BlobGarbageMeter blob_garbage_meter;
  ASSERT_OK(blob_garbage_meter.ProcessInFlow(key_slice, inflow_value));
  ASSERT_OK(blob_garbage_meter.ProcessOutFlow(key_slice, outflow_value));

  const auto& flows = blob_garbage_meter.flows();
  ASSERT_EQ(flows.size(), 2);

  constexpr size_t kUserKeySize = sizeof(user_key) - 1;
  const uint64_t default_bytes =
      default_blob.size() +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(kUserKeySize);
  const uint64_t attr_bytes =
      attr_blob.size() +
      BlobLogRecord::CalculateAdjustmentForRecordHeader(kUserKeySize);

  {
    const auto it = flows.find(default_blob.file_number());
    ASSERT_NE(it, flows.end());
    ASSERT_EQ(it->second.GetInFlow().GetCount(), 1);
    ASSERT_EQ(it->second.GetInFlow().GetBytes(), default_bytes);
    ASSERT_EQ(it->second.GetOutFlow().GetCount(), 1);
    ASSERT_EQ(it->second.GetOutFlow().GetBytes(), default_bytes);
    ASSERT_FALSE(it->second.HasGarbage());
  }

  {
    const auto it = flows.find(attr_blob.file_number());
    ASSERT_NE(it, flows.end());
    ASSERT_EQ(it->second.GetInFlow().GetCount(), 1);
    ASSERT_EQ(it->second.GetInFlow().GetBytes(), attr_bytes);
    ASSERT_EQ(it->second.GetOutFlow().GetCount(), 0);
    ASSERT_EQ(it->second.GetOutFlow().GetBytes(), 0);
    ASSERT_TRUE(it->second.HasGarbage());
    ASSERT_EQ(it->second.GetGarbageCount(), 1);
    ASSERT_EQ(it->second.GetGarbageBytes(), attr_bytes);
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
