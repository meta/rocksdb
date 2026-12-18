//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

package org.rocksdb.util;

import static org.rocksdb.util.BufferUtil.CheckBounds;

import java.nio.ByteBuffer;
import org.rocksdb.BuiltinComparator;

/**
 * Encoding and decoding of unsigned 64-bit timestamps for
 * {@link BuiltinComparator#BYTEWISE_COMPARATOR_WITH_U64_TS} and
 * {@link BuiltinComparator#REVERSE_BYTEWISE_COMPARATOR_WITH_U64_TS}.
 *
 * <p>Timestamps use eight little-endian bytes. All bits of a {@code long} are preserved;
 * negative values represent unsigned timestamps at or above 2^63, and {@code -1L}
 * is the maximum timestamp. Use {@link Long#compareUnsigned(long, long)} to compare
 * decoded timestamps.
 */
public final class TimestampUtil {
  private TimestampUtil() {}

  /**
   * Encodes an unsigned 64-bit timestamp as eight little-endian bytes.
   *
   * @param timestamp the unsigned timestamp represented by a {@code long}
   *
   * @return a new array containing the encoded timestamp
   *
   * @see #encodeU64Ts(long, byte[], int)
   */
  public static byte[] encodeU64Ts(final long timestamp) {
    final byte[] encoded = new byte[Long.BYTES];
    encodeU64Ts(timestamp, encoded, 0);
    return encoded;
  }

  /**
   * Encodes an unsigned 64-bit timestamp in a new heap buffer as eight little-endian bytes.
   *
   * @param timestamp the unsigned timestamp represented by a {@code long}
   *
   * @return a new heap buffer with position zero and limit eight, ready for reading
   *
   * @see #encodeU64Ts(long, ByteBuffer, int)
   */
  public static ByteBuffer encodeU64TsToBuffer(final long timestamp) {
    final ByteBuffer encoded = ByteBuffer.allocate(Long.BYTES);
    encodeU64Ts(timestamp, encoded, 0);
    return encoded;
  }

  /**
   * Writes an unsigned 64-bit timestamp as eight little-endian bytes into an existing array.
   * Bytes outside the selected region are unchanged.
   *
   * @param timestamp the unsigned timestamp represented by a {@code long}
   * @param destination the array to write into
   * @param offset the index of the first byte to write
   *
   * @throws IndexOutOfBoundsException if the eight-byte region is outside the array
   * @throws NullPointerException if {@code destination} is null
   */
  public static void encodeU64Ts(final long timestamp, final byte[] destination, final int offset) {
    CheckBounds(offset, Long.BYTES, destination.length);
    for (int i = 0; i < Long.BYTES; ++i) {
      destination[offset + i] = (byte) (timestamp >>> (Byte.SIZE * i));
    }
  }

  /**
   * Writes an unsigned 64-bit timestamp as eight little-endian bytes into an existing buffer.
   * Bytes outside the selected region are unchanged.
   *
   * <p>The offset is an absolute index in this buffer's view, independent of its position.
   * The position, limit and byte order are unchanged. Both heap and direct buffers are supported.
   *
   * @param timestamp the unsigned timestamp represented by a {@code long}
   * @param destination the buffer to write into
   * @param offset the index of the first byte to write
   *
   * @throws IndexOutOfBoundsException if the eight-byte region is outside the buffer's limit
   * @throws java.nio.ReadOnlyBufferException if {@code destination} is read-only
   * @throws NullPointerException if {@code destination} is null
   */
  public static void encodeU64Ts(
      final long timestamp, final ByteBuffer destination, final int offset) {
    CheckBounds(offset, Long.BYTES, destination.limit());
    for (int i = 0; i < Long.BYTES; ++i) {
      destination.put(offset + i, (byte) (timestamp >>> (Byte.SIZE * i)));
    }
  }

  /**
   * Decodes an eight-byte little-endian unsigned timestamp from an array.
   *
   * @param timestamp the encoded timestamp
   *
   * @return the unsigned timestamp represented by a {@code long}, preserving all bits
   *
   * @throws IllegalArgumentException if the array does not contain exactly eight bytes
   * @throws NullPointerException if {@code timestamp} is null
   *
   * @see #decodeU64Ts(byte[], int)
   */
  public static long decodeU64Ts(final byte[] timestamp) {
    if (timestamp.length != Long.BYTES) {
      throw new IllegalArgumentException("U64 timestamp must contain exactly 8 bytes.");
    }
    return decodeU64Ts(timestamp, 0);
  }

  /**
   * Decodes an eight-byte little-endian unsigned timestamp at a given array offset.
   *
   * @param timestamp the array containing the encoded timestamp
   * @param offset the index of the first byte to read
   *
   * @return the unsigned timestamp represented by a {@code long}, preserving all bits
   *
   * @throws IndexOutOfBoundsException if the eight-byte region is outside the array
   * @throws NullPointerException if {@code timestamp} is null
   */
  public static long decodeU64Ts(final byte[] timestamp, final int offset) {
    CheckBounds(offset, Long.BYTES, timestamp.length);
    long decoded = 0;
    for (int i = 0; i < Long.BYTES; ++i) {
      decoded |= (timestamp[offset + i] & 0xffL) << (Byte.SIZE * i);
    }
    return decoded;
  }

  /**
   * Decodes an eight-byte little-endian unsigned timestamp from a buffer's position to its limit.
   * The position, limit and byte order are unchanged. Heap, direct and read-only buffers
   * are supported.
   *
   * @param timestamp the buffer containing exactly eight remaining timestamp bytes
   *
   * @return the unsigned timestamp represented by a {@code long}, preserving all bits
   *
   * @throws IllegalArgumentException if the buffer does not have exactly eight remaining bytes
   * @throws NullPointerException if {@code timestamp} is null
   *
   * @see #decodeU64Ts(ByteBuffer, int)
   */
  public static long decodeU64Ts(final ByteBuffer timestamp) {
    if (timestamp.remaining() != Long.BYTES) {
      throw new IllegalArgumentException("U64 timestamp must contain exactly 8 bytes.");
    }
    return decodeU64Ts(timestamp, timestamp.position());
  }

  /**
   * Decodes an eight-byte little-endian unsigned timestamp at a given buffer offset.
   *
   * <p>The offset is an absolute index in this buffer's view, independent of its position.
   * The position, limit and byte order are unchanged. Heap, direct and read-only buffers
   * are supported.
   *
   * @param timestamp the buffer containing the encoded timestamp
   * @param offset the index of the first byte to read
   *
   * @return the unsigned timestamp represented by a {@code long}, preserving all bits
   *
   * @throws IndexOutOfBoundsException if the eight-byte region is outside the buffer's limit
   * @throws NullPointerException if {@code timestamp} is null
   */
  public static long decodeU64Ts(final ByteBuffer timestamp, final int offset) {
    CheckBounds(offset, Long.BYTES, timestamp.limit());
    long decoded = 0;
    for (int i = 0; i < Long.BYTES; ++i) {
      decoded |= (timestamp.get(offset + i) & 0xffL) << (Byte.SIZE * i);
    }
    return decoded;
  }
}
