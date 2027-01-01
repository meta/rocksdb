//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

package org.rocksdb.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.rocksdb.util.TimestampUtil.decodeU64Ts;
import static org.rocksdb.util.TimestampUtil.encodeU64Ts;
import static org.rocksdb.util.TimestampUtil.encodeU64TsToBuffer;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.util.Arrays;
import org.junit.Test;

public class TimestampUtilTest {
  private static final long TIMESTAMP = 0x8102ff0405800708L;
  private static final byte[] ENCODED = {8, 7, -128, 5, 4, -1, 2, -127};
  private static final byte SENTINEL = 90;

  @Test
  public void u64TimestampEncoding() {
    final long[] timestamps = {0, 0x0102030405060708L, Long.MAX_VALUE, Long.MIN_VALUE, -1L};
    final byte[][] encoded = {new byte[8], {8, 7, 6, 5, 4, 3, 2, 1},
        {-1, -1, -1, -1, -1, -1, -1, 127}, {0, 0, 0, 0, 0, 0, 0, -128},
        {-1, -1, -1, -1, -1, -1, -1, -1}};
    for (int i = 0; i < timestamps.length; i++) {
      assertThat(encodeU64Ts(timestamps[i])).isEqualTo(encoded[i]);
      assertThat(decodeU64Ts(encoded[i])).isEqualTo(timestamps[i]);
      final ByteBuffer buffer = encodeU64TsToBuffer(timestamps[i]);
      assertThat(buffer.isDirect()).isFalse();
      assertThat(buffer.position()).isZero();
      assertThat(buffer.limit()).isEqualTo(8);
      assertThat(buffer.remaining()).isEqualTo(8);
      assertThat(bytes(buffer)).isEqualTo(encoded[i]);
    }
  }

  @Test
  public void allocatedResultsHaveIndependentStorage() {
    final byte[] first = encodeU64Ts(TIMESTAMP);
    final byte[] second = encodeU64Ts(TIMESTAMP);
    first[0] = 0;
    assertThat(second).isEqualTo(ENCODED);

    final ByteBuffer firstBuffer = encodeU64TsToBuffer(TIMESTAMP);
    final ByteBuffer secondBuffer = encodeU64TsToBuffer(TIMESTAMP);
    firstBuffer.put(0, (byte) 0);
    assertThat(bytes(secondBuffer)).isEqualTo(ENCODED);
  }

  @Test
  public void arrayOffsetsPreserveSurroundingBytes() {
    final byte[] output = new byte[12];
    Arrays.fill(output, SENTINEL);
    encodeU64Ts(TIMESTAMP, output, 2);
    assertThat(output).isEqualTo(new byte[] {90, 90, 8, 7, -128, 5, 4, -1, 2, -127, 90, 90});

    final byte[] input = {90, 8, 7, -128, 5, 4, -1, 2, -127, 90};
    assertThat(decodeU64Ts(input, 1)).isEqualTo(TIMESTAMP);
  }

  @Test
  public void bufferOffsetsUseViewIndicesAndPreserveState() {
    for (final boolean direct : new boolean[] {false, true}) {
      for (final ByteOrder order :
          new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
        final ByteBuffer storage = direct ? ByteBuffer.allocateDirect(24) : ByteBuffer.allocate(24);
        for (int i = 0; i < storage.capacity(); i++) {
          storage.put(i, SENTINEL);
        }
        storage.position(5);
        storage.limit(21);
        final ByteBuffer view = storage.slice();
        view.limit(10);
        view.position(3);
        view.order(order);
        encodeU64Ts(TIMESTAMP, view, 2);
        assertBufferState(view, 3, 10, order);
        final byte[] expected = new byte[24];
        Arrays.fill(expected, SENTINEL);
        System.arraycopy(ENCODED, 0, expected, 7, 8);
        assertThat(bytes(storage)).as("direct=%s, order=%s", direct, order).isEqualTo(expected);

        for (int i = 0; i < ENCODED.length; i++) {
          view.put(i + 1, ENCODED[i]);
        }
        assertThat(decodeU64Ts(view, 1))
            .as("direct=%s, order=%s", direct, order)
            .isEqualTo(TIMESTAMP);
        assertBufferState(view, 3, 10, order);
      }
    }
  }

  @Test
  public void decodeRemainingBytesWithoutConsumingReadOnlyBuffer() {
    final byte[] input = {90, 90, 8, 7, -128, 5, 4, -1, 2, -127, 90};
    for (final boolean direct : new boolean[] {false, true}) {
      final ByteBuffer storage =
          direct ? ByteBuffer.allocateDirect(input.length) : ByteBuffer.allocate(input.length);
      storage.put(input);
      final ByteBuffer buffer = storage.asReadOnlyBuffer();
      buffer.position(2);
      buffer.limit(10);
      buffer.order(ByteOrder.BIG_ENDIAN);
      assertThat(decodeU64Ts(buffer)).isEqualTo(TIMESTAMP);
      assertBufferState(buffer, 2, 10, ByteOrder.BIG_ENDIAN);
      assertThat(decodeU64Ts(buffer, 2)).isEqualTo(TIMESTAMP);
      assertBufferState(buffer, 2, 10, ByteOrder.BIG_ENDIAN);
      assertThatThrownBy(() -> encodeU64Ts(TIMESTAMP, buffer, 2))
          .isInstanceOf(ReadOnlyBufferException.class);
      assertThat(bytes(storage)).isEqualTo(input);
      assertBufferState(buffer, 2, 10, ByteOrder.BIG_ENDIAN);
    }
  }

  @Test
  public void decodeU64TsRejectsInvalidLength() {
    for (final int length : new int[] {0, 7, 9}) {
      assertThatThrownBy(() -> decodeU64Ts(new byte[length]))
          .isInstanceOf(IllegalArgumentException.class);
      final ByteBuffer buffer = ByteBuffer.allocate(12);
      buffer.position(2);
      buffer.limit(2 + length);
      buffer.order(ByteOrder.LITTLE_ENDIAN);
      assertThatThrownBy(() -> decodeU64Ts(buffer)).isInstanceOf(IllegalArgumentException.class);
      assertBufferState(buffer, 2, 2 + length, ByteOrder.LITTLE_ENDIAN);
    }
  }

  @Test
  public void invalidArrayRangesDoNotWrite() {
    final byte[] output = new byte[10];
    Arrays.fill(output, SENTINEL);
    final byte[] original = output.clone();
    for (final int offset : new int[] {-1, 3, Integer.MAX_VALUE}) {
      assertThatThrownBy(() -> encodeU64Ts(TIMESTAMP, output, offset))
          .isInstanceOf(IndexOutOfBoundsException.class);
      assertThat(output).isEqualTo(original);
      assertThatThrownBy(() -> decodeU64Ts(output, offset))
          .isInstanceOf(IndexOutOfBoundsException.class);
    }
  }

  @Test
  public void invalidBufferRangesRespectLimitAndDoNotWrite() {
    for (final boolean direct : new boolean[] {false, true}) {
      final ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(16) : ByteBuffer.allocate(16);
      for (int i = 0; i < buffer.capacity(); i++) {
        buffer.put(i, SENTINEL);
      }
      buffer.position(1);
      buffer.limit(10);
      buffer.order(ByteOrder.LITTLE_ENDIAN);
      final byte[] original = bytes(buffer);
      for (final int offset : new int[] {-1, 3, Integer.MAX_VALUE}) {
        assertThatThrownBy(() -> encodeU64Ts(TIMESTAMP, buffer, offset))
            .as("direct=%s, offset=%s", direct, offset)
            .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(bytes(buffer)).isEqualTo(original);
        assertBufferState(buffer, 1, 10, ByteOrder.LITTLE_ENDIAN);
        assertThatThrownBy(() -> decodeU64Ts(buffer, offset))
            .as("direct=%s, offset=%s", direct, offset)
            .isInstanceOf(IndexOutOfBoundsException.class);
        assertBufferState(buffer, 1, 10, ByteOrder.LITTLE_ENDIAN);
      }
    }
  }

  private static byte[] bytes(final ByteBuffer buffer) {
    final ByteBuffer copy = buffer.duplicate();
    copy.clear();
    final byte[] result = new byte[copy.remaining()];
    copy.get(result);
    return result;
  }

  private static void assertBufferState(
      final ByteBuffer buffer, final int position, final int limit, final ByteOrder order) {
    assertThat(buffer.position()).isEqualTo(position);
    assertThat(buffer.limit()).isEqualTo(limit);
    assertThat(buffer.order()).isEqualTo(order);
  }
}
