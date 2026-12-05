//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

package org.rocksdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.rocksdb.util.TimestampUtil.encodeU64Ts;

import java.nio.ByteBuffer;

final class TimestampedWriteTestHelper {
  private TimestampedWriteTestHelper() {}

  static void assertTimestampedWritesAreNotSupported(
      final RocksDB db, final ColumnFamilyHandle cf, final WriteOptions write) {
    final byte[] key = "key".getBytes(UTF_8);
    final byte[] value = "value".getBytes(UTF_8);
    final byte[] timestamp = encodeU64Ts(10);
    final long sequenceNumber = db.getLatestSequenceNumber();
    final byte[] keySlice = new byte[key.length + 2];
    final byte[] timestampSlice = new byte[timestamp.length + 2];
    final byte[] valueSlice = new byte[value.length + 2];
    System.arraycopy(key, 0, keySlice, 1, key.length);
    System.arraycopy(timestamp, 0, timestampSlice, 1, timestamp.length);
    System.arraycopy(value, 0, valueSlice, 1, value.length);
    assertThatThrownBy(() -> db.put(key, timestamp, value))
        .as("put: byte timestamp, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(()
                           -> db.put(keySlice, 1, key.length, timestampSlice, 1, timestamp.length,
                               valueSlice, 1, value.length))
        .as("put: byte timestamp, regions, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(write, key, timestamp, value))
        .as("put: byte timestamp, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(()
                           -> db.put(write, keySlice, 1, key.length, timestampSlice, 1,
                               timestamp.length, valueSlice, 1, value.length))
        .as("put: byte timestamp, regions, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(cf, key, timestamp, value))
        .as("put: byte timestamp, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(()
                           -> db.put(cf, keySlice, 1, key.length, timestampSlice, 1,
                               timestamp.length, valueSlice, 1, value.length))
        .as("put: byte timestamp, regions, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(cf, write, key, timestamp, value))
        .as("put: byte timestamp, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(()
                           -> db.put(cf, write, keySlice, 1, key.length, timestampSlice, 1,
                               timestamp.length, valueSlice, 1, value.length))
        .as("put: byte timestamp, regions, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(key, timestamp))
        .as("delete: byte timestamp, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.delete(keySlice, 1, key.length, timestampSlice, 1, timestamp.length))
        .as("delete: byte timestamp, regions, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(write, key, timestamp))
        .as("delete: byte timestamp, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.delete(write, keySlice, 1, key.length, timestampSlice, 1, timestamp.length))
        .as("delete: byte timestamp, regions, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, key, timestamp))
        .as("delete: byte timestamp, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.delete(cf, keySlice, 1, key.length, timestampSlice, 1, timestamp.length))
        .as("delete: byte timestamp, regions, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, write, key, timestamp))
        .as("delete: byte timestamp, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.delete(cf, write, keySlice, 1, key.length, timestampSlice, 1, timestamp.length))
        .as("delete: byte timestamp, regions, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(key, Long.MIN_VALUE, value))
        .as("put: long timestamp, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.put(keySlice, 1, key.length, Long.MIN_VALUE, valueSlice, 1, value.length))
        .as("put: long timestamp, regions, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(write, key, Long.MIN_VALUE, value))
        .as("put: long timestamp, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.put(write, keySlice, 1, key.length, Long.MIN_VALUE, valueSlice, 1, value.length))
        .as("put: long timestamp, regions, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(cf, key, Long.MIN_VALUE, value))
        .as("put: long timestamp, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
        () -> db.put(cf, keySlice, 1, key.length, Long.MIN_VALUE, valueSlice, 1, value.length))
        .as("put: long timestamp, regions, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.put(cf, write, key, Long.MIN_VALUE, value))
        .as("put: long timestamp, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(()
                           -> db.put(cf, write, keySlice, 1, key.length, Long.MIN_VALUE, valueSlice,
                               1, value.length))
        .as("put: long timestamp, regions, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(key, -1L))
        .as("delete: long timestamp, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(keySlice, 1, key.length, -1L))
        .as("delete: long timestamp, regions, default CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(write, key, -1L))
        .as("delete: long timestamp, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(write, keySlice, 1, key.length, -1L))
        .as("delete: long timestamp, regions, default CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, key, -1L))
        .as("delete: long timestamp, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, keySlice, 1, key.length, -1L))
        .as("delete: long timestamp, regions, named CF, default options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, write, key, -1L))
        .as("delete: long timestamp, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> db.delete(cf, write, keySlice, 1, key.length, -1L))
        .as("delete: long timestamp, regions, named CF, explicit options")
        .isInstanceOf(UnsupportedOperationException.class);
    for (final boolean direct : new boolean[] {false, true}) {
      final ByteBuffer keyBuffer = timestampedWriteBuffer(keySlice, direct);
      final ByteBuffer timestampBuffer = timestampedWriteBuffer(timestampSlice, direct);
      final ByteBuffer valueBuffer = timestampedWriteBuffer(valueSlice, direct);
      assertThatThrownBy(() -> db.put(write, keyBuffer, timestampBuffer, valueBuffer))
          .as("put: buffers, default CF, explicit options, direct=%s", direct)
          .isInstanceOf(UnsupportedOperationException.class);
      assertTimestampedWriteBufferUnchanged(keyBuffer, keySlice, "put default CF: key");
      assertTimestampedWriteBufferUnchanged(
          timestampBuffer, timestampSlice, "put default CF: timestamp");
      assertTimestampedWriteBufferUnchanged(valueBuffer, valueSlice, "put default CF: value");
      assertThatThrownBy(() -> db.put(cf, write, keyBuffer, timestampBuffer, valueBuffer))
          .as("put: buffers, named CF, explicit options, direct=%s", direct)
          .isInstanceOf(UnsupportedOperationException.class);
      assertTimestampedWriteBufferUnchanged(keyBuffer, keySlice, "put named CF: key");
      assertTimestampedWriteBufferUnchanged(
          timestampBuffer, timestampSlice, "put named CF: timestamp");
      assertTimestampedWriteBufferUnchanged(valueBuffer, valueSlice, "put named CF: value");
      assertThatThrownBy(() -> db.delete(write, keyBuffer, timestampBuffer))
          .as("delete: buffers, default CF, explicit options, direct=%s", direct)
          .isInstanceOf(UnsupportedOperationException.class);
      assertTimestampedWriteBufferUnchanged(keyBuffer, keySlice, "delete default CF: key");
      assertTimestampedWriteBufferUnchanged(
          timestampBuffer, timestampSlice, "delete default CF: timestamp");
      assertThatThrownBy(() -> db.delete(cf, write, keyBuffer, timestampBuffer))
          .as("delete: buffers, named CF, explicit options, direct=%s", direct)
          .isInstanceOf(UnsupportedOperationException.class);
      assertTimestampedWriteBufferUnchanged(keyBuffer, keySlice, "delete named CF: key");
      assertTimestampedWriteBufferUnchanged(
          timestampBuffer, timestampSlice, "delete named CF: timestamp");
    }
    assertThat(db.getLatestSequenceNumber())
        .as("sequence number after rejected timestamped writes")
        .isEqualTo(sequenceNumber);
  }

  private static ByteBuffer timestampedWriteBuffer(final byte[] bytes, final boolean direct) {
    final ByteBuffer buffer =
        direct ? ByteBuffer.allocateDirect(bytes.length) : ByteBuffer.allocate(bytes.length);
    buffer.put(bytes);
    buffer.position(1);
    buffer.limit(bytes.length - 1);
    return buffer;
  }

  private static void assertTimestampedWriteBufferUnchanged(
      final ByteBuffer buffer, final byte[] bytes, final String context) {
    assertThat(buffer.position())
        .as("%s position (direct=%s)", context, buffer.isDirect())
        .isEqualTo(1);
    assertThat(buffer.limit())
        .as("%s limit (direct=%s)", context, buffer.isDirect())
        .isEqualTo(bytes.length - 1);
    final byte[] actual = new byte[buffer.capacity()];
    final ByteBuffer contents = buffer.duplicate();
    contents.clear();
    contents.get(actual);
    assertThat(actual).as("%s contents (direct=%s)", context, buffer.isDirect()).isEqualTo(bytes);
  }
}
