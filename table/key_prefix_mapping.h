//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#pragma once

#include <string>

#include "db/dbformat.h"
#include "rocksdb/options.h"

namespace ROCKSDB_NAMESPACE {

Status ValidateSstKeyPrefixMapping(const SstKeyPrefixMapping& mapping,
                                   const Comparator* comparator);
Status MapSstPrefixKey(const SstKeyPrefixMapping& mapping, const Slice& key,
                       bool to_logical, bool internal_key, std::string* result);
// Replaces physical file bounds with their mapped logical bounds. Bounded
// mappings intersect the file range with the half-open source prefix range.
Status MapSstFilePrefixBounds(const SstKeyPrefixMapping& mapping,
                              const Comparator* comparator,
                              InternalKey* smallest, InternalKey* largest);

}  // namespace ROCKSDB_NAMESPACE
