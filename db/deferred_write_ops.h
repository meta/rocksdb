//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstddef>
#include <cstdint>

#include "db/wide/wide_column_serialization.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/wide_columns.h"
#include "util/autovector.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// Logical Put / PutEntity operations recorded by a write fast path instead of
// being serialized into a WriteBatch up front. The write path builds the
// applied WriteBatch from them once it knows how each value is stored, so a
// value that ends up in a blob file is copied only into that file, never
// into an intermediate batch. All referenced bytes belong to the caller and
// stay valid until its write returns.
struct DeferredWriteOps {
  struct Op {
    uint32_t column_family_id = 0;
    Slice key;
    // Put only: the value.
    Slice value;
    // PutEntity only: the columns, sorted by name.
    WideColumns sorted_columns;
    bool is_entity = false;
  };

  autovector<Op, 1> ops;

  // Bytes of the records that a WriteBatch holding the ops would have, as
  // its write statistics and size limits count them.
  size_t EncodedSize() const {
    size_t size = 0;
    for (const Op& op : ops) {
      const size_t value_size =
          op.is_entity
              ? WideColumnSerialization::SerializedSizeV1(op.sorted_columns)
              : op.value.size();
      size +=
          1 +
          (op.column_family_id == 0 ? 0 : VarintLength(op.column_family_id)) +
          VarintLength(op.key.size()) + op.key.size() +
          VarintLength(value_size) + value_size;
    }
    return size;
  }
};

}  // namespace ROCKSDB_NAMESPACE
