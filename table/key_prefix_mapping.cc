//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#include "table/key_prefix_mapping.h"

namespace ROCKSDB_NAMESPACE {

Status ValidateSstKeyPrefixMapping(const SstKeyPrefixMapping& m,
                                   const Comparator* comparator) {
  const Slice comparator_name(comparator->Name());
  const bool forward = comparator_name == Slice(BytewiseComparator()->Name());
  if (comparator->timestamp_size() != 0 ||
      (!forward &&
       comparator_name != Slice(ReverseBytewiseComparator()->Name()))) {
    return Status::NotSupported(
        "Prefix mapping requires a bytewise comparator without timestamps");
  }
  if (m.bounded && !forward) {
    return Status::NotSupported(
        "Bounded prefix mapping requires the forward bytewise comparator");
  }
  auto successor = [](std::string prefix) {
    for (size_t i = prefix.size(); i > 0; --i) {
      unsigned char byte = static_cast<unsigned char>(prefix[i - 1]);
      if (byte != 255) {
        prefix[i - 1] = static_cast<char>(byte + 1);
        prefix.resize(i);
        return prefix;
      }
    }
    return std::string();
  };
  if (m.source_prefix.empty() || m.target_prefix.empty() ||
      Slice(m.source_limit).starts_with(m.source_prefix) ||
      Slice(m.target_limit).starts_with(m.target_prefix) ||
      Slice(m.source_prefix).compare(m.source_limit) >= 0 ||
      Slice(m.target_prefix).compare(m.target_limit) >= 0 ||
      m.source_limit != successor(m.source_prefix) ||
      m.target_limit != successor(m.target_prefix)) {
    return Status::InvalidArgument(
        "Invalid prefix mapping or exclusive limits");
  }
  return Status::OK();
}

Status MapSstPrefixKey(const SstKeyPrefixMapping& m, const Slice& key,
                       bool to_logical, bool internal_key,
                       std::string* result) {
  if (internal_key && key.size() < kNumInternalBytes) {
    return Status::Corruption("Mapped internal key is too short");
  }
  const Slice user = internal_key ? ExtractUserKey(key) : key;
  const std::string& from = to_logical ? m.source_prefix : m.target_prefix;
  const std::string& to = to_logical ? m.target_prefix : m.source_prefix;
  const std::string& limit = to_logical ? m.source_limit : m.target_limit;
  const std::string& new_limit = to_logical ? m.target_limit : m.source_limit;
  if (user == Slice(limit)) {
    result->assign(new_limit);
  } else if (user.starts_with(from)) {
    result->assign(to);
    result->append(user.data() + from.size(), user.size() - from.size());
  } else {
    return Status::Corruption("Key outside mapped SST prefix");
  }
  if (internal_key) {
    result->append(key.data() + user.size(), kNumInternalBytes);
  }
  return Status::OK();
}

Status MapSstFilePrefixBounds(const SstKeyPrefixMapping& mapping,
                              const Comparator* comparator,
                              InternalKey* smallest, InternalKey* largest) {
  Status s = ValidateSstKeyPrefixMapping(mapping, comparator);
  if (!s.ok()) {
    return s;
  }
  if (mapping.bounded) {
    if (!smallest->Valid() || !largest->Valid()) {
      return Status::Corruption("Invalid physical SST bounds");
    }
    // The inclusive fence must precede all real keys at source_prefix, but
    // sort strictly after an exclusive range-end sentinel at the same key.
    const InternalKey lower(mapping.source_prefix, kMaxSequenceNumber,
                            kTypeValue);
    const InternalKey upper =
        RangeTombstone(mapping.source_prefix, mapping.source_limit,
                       kMaxSequenceNumber)
            .SerializeEndKey();
    const InternalKeyComparator icmp(comparator);
    if (icmp.Compare(*smallest, *largest) > 0) {
      return Status::Corruption("Physical SST bounds are out of order");
    }
    if (icmp.Compare(*largest, lower) < 0 ||
        icmp.Compare(*smallest, upper) >= 0) {
      return Status::InvalidArgument("SST does not overlap mapped prefix");
    }
    if (icmp.Compare(*smallest, lower) < 0) {
      *smallest = lower;
    }
    if (icmp.Compare(*largest, upper) > 0) {
      *largest = upper;
    }
  }
  const bool forward =
      comparator->Compare(mapping.source_prefix, mapping.source_limit) < 0;
  for (InternalKey* bound : {smallest, largest}) {
    ParsedInternalKey parsed;
    s = ParseInternalKey(bound->Encode(), &parsed, false);
    if (!s.ok()) {
      return s;
    }
    const bool exclusive_end = forward && bound == largest &&
                               parsed.type == kTypeRangeDeletion &&
                               parsed.sequence == kMaxSequenceNumber &&
                               parsed.user_key == Slice(mapping.source_limit);
    if (!parsed.user_key.starts_with(mapping.source_prefix) && !exclusive_end) {
      return Status::InvalidArgument(
          "Mapped SST spans more than one source prefix");
    }
    std::string logical;
    s = MapSstPrefixKey(mapping, bound->Encode(), true, true, &logical);
    if (!s.ok()) {
      return s;
    }
    bound->DecodeFrom(logical);
  }
  return s;
}

}  // namespace ROCKSDB_NAMESPACE
