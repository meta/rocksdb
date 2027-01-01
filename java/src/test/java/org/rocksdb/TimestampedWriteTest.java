//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
package org.rocksdb;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.rocksdb.util.TimestampUtil.encodeU64Ts;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;
import java.util.Arrays;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TimestampedWriteTest {
  @ClassRule
  public static final RocksNativeLibraryResource ROCKS_NATIVE_LIBRARY_RESOURCE =
      new RocksNativeLibraryResource();

  @Rule public TemporaryFolder dbFolder = new TemporaryFolder();

  @Test
  public void timestampedWritesPreserveHistory() throws Exception {
    for (final BuiltinComparator comparator :
        new BuiltinComparator[] {BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS,
            BuiltinComparator.REVERSE_BYTEWISE_COMPARATOR_WITH_U64_TS}) {
      final String path = dbFolder.newFolder().getAbsolutePath();
      final byte[] key = "key".getBytes(UTF_8);
      final byte[] first = "first".getBytes(UTF_8);
      final byte[] second = "second".getBytes(UTF_8);
      try (final Options options = new Options().setCreateIfMissing(true).setComparator(comparator);
          final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(comparator);
          final WriteOptions write = new WriteOptions()) {
        try (final RocksDB db = RocksDB.open(options, path);
            final ColumnFamilyHandle cf = db.createColumnFamily(
                new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions))) {
          db.put(write, key, encodeU64Ts(10), first);
          db.put(write, key, encodeU64Ts(Long.MIN_VALUE), second);
          db.delete(write, key, encodeU64Ts(-1L));
          db.put(cf, write, key, encodeU64Ts(10), first);
          db.put(cf, write, key, encodeU64Ts(Long.MIN_VALUE), second);
          db.delete(cf, write, key, encodeU64Ts(-1L));
          assertHistory(db, db.getDefaultColumnFamily(), key, first, second);
          assertHistory(db, cf, key, first, second);
          db.compactRange();
          assertHistory(db, db.getDefaultColumnFamily(), key, first, second);
          db.dropColumnFamily(cf);
        }
        try (final RocksDB db = RocksDB.open(options, path)) {
          assertHistory(db, db.getDefaultColumnFamily(), key, first, second);
        }
      }
    }
  }

  @Test
  public void timestampedWritesAcceptEmptyKeysAndValues() throws Exception {
    final byte[] empty = new byte[0];
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final WriteOptions write = new WriteOptions();
        final Slice initial = new Slice(encodeU64Ts(10));
        final Slice deleted = new Slice(encodeU64Ts(20));
        final ReadOptions read = new ReadOptions()) {
      db.put(write, empty, encodeU64Ts(10), empty);
      db.delete(db.getDefaultColumnFamily(), write, empty, encodeU64Ts(20));
      assertThat(db.get(read.setTimestamp(initial), empty)).isEmpty();
      assertThat(db.get(read.setTimestamp(deleted), empty)).isNull();
      try (final Slice directValue = new Slice(encodeU64Ts(30));
          final Slice directDeleted = new Slice(encodeU64Ts(40))) {
        db.put(write, ByteBuffer.allocateDirect(0), inputBuffer(encodeU64Ts(30), true, 0),
            ByteBuffer.allocateDirect(0));
        assertThat(db.get(read.setTimestamp(directValue), empty)).isEmpty();
        db.delete(write, ByteBuffer.allocateDirect(0), inputBuffer(encodeU64Ts(40), true, 0));
        assertThat(db.get(read.setTimestamp(directDeleted), empty)).isNull();
      }
    }
  }

  @Test
  public void invalidTimestampsReportNativeErrors() throws Exception {
    final byte[] key = {1};
    final byte[] value = {2};
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final WriteOptions write = new WriteOptions()) {
      db.put(write, key, encodeU64Ts(10), value);
      for (final byte[] invalid : new byte[][] {new byte[0], new byte[7], new byte[9]}) {
        try {
          db.put(write, key, invalid, value);
          fail("Expected an invalid timestamp to be rejected");
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
        }
        try {
          db.delete(db.getDefaultColumnFamily(), write, key, invalid);
          fail("Expected an invalid timestamp to be rejected");
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
        }
      }
      try (final Slice ts = new Slice(encodeU64Ts(10));
          final ReadOptions read = new ReadOptions().setTimestamp(ts)) {
        assertThat(db.get(read, key)).isEqualTo(value);
      }
    }
    try (final Options options = new Options().setCreateIfMissing(true);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final WriteOptions write = new WriteOptions()) {
      try {
        db.put(write, key, encodeU64Ts(10), value);
        fail("Expected an invalid timestamp to be rejected");
      } catch (final RocksDBException e) {
        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
      }
      try {
        db.delete(write, key, encodeU64Ts(10));
        fail("Expected an invalid timestamp to be rejected");
      } catch (final RocksDBException e) {
        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
      }
    }
  }

  @Test
  public void fullHistoryTsLow() throws Exception {
    final byte[] key = "key".getBytes(UTF_8);
    final byte[] first = "first".getBytes(UTF_8);
    final byte[] second = "second".getBytes(UTF_8);
    final String path = dbFolder.newFolder().getAbsolutePath();
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final WriteOptions write = new WriteOptions();
        final Slice initial = new Slice(encodeU64Ts(10));
        final Slice retained = new Slice(encodeU64Ts(Long.MIN_VALUE));
        final Slice deleted = new Slice(encodeU64Ts(-1L));
        final ReadOptions read = new ReadOptions()) {
      try (final RocksDB db = RocksDB.open(options, path);
          final ColumnFamilyHandle cf = db.createColumnFamily(
              new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions))) {
        assertThat(db.getFullHistoryTsLow(null)).isEmpty();
        assertThat(db.getFullHistoryTsLow(cf)).isEmpty();
        for (final ColumnFamilyHandle handle :
            new ColumnFamilyHandle[] {db.getDefaultColumnFamily(), cf}) {
          db.put(handle, write, key, encodeU64Ts(10), first);
          db.put(handle, write, key, encodeU64Ts(Long.MIN_VALUE), second);
          db.delete(handle, write, key, encodeU64Ts(-1L));
        }
        db.increaseFullHistoryTsLow(null, encodeU64Ts(10));
        assertThat(db.getFullHistoryTsLow(null)).isEqualTo(encodeU64Ts(10));
        assertThat(db.get(read.setTimestamp(initial), key)).isEqualTo(first);
        db.increaseFullHistoryTsLow(null, encodeU64Ts(Long.MIN_VALUE));
        assertThat(db.getFullHistoryTsLow(db.getDefaultColumnFamily()))
            .isEqualTo(encodeU64Ts(Long.MIN_VALUE));
        assertThat(db.getFullHistoryTsLow(cf)).isEmpty();
        db.increaseFullHistoryTsLow(cf, encodeU64Ts(-1L));
        assertThat(db.getFullHistoryTsLow(cf)).isEqualTo(encodeU64Ts(-1L));
        assertThat(db.getFullHistoryTsLow(null)).isEqualTo(encodeU64Ts(Long.MIN_VALUE));
        db.compactRange();
        db.compactRange(cf);
        try {
          db.get(read.setTimestamp(initial), key);
          fail("Expected a read below the full history timestamp low bound to be rejected");
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
        }
        assertThat(db.get(read.setTimestamp(retained), key)).isEqualTo(second);
        assertThat(db.get(read.setTimestamp(deleted), key)).isNull();
        assertThat(db.get(cf, read, key)).isNull();
        db.dropColumnFamily(cf);
      }
      try (final RocksDB db = RocksDB.open(options, path)) {
        assertThat(db.getFullHistoryTsLow(null)).isEqualTo(encodeU64Ts(Long.MIN_VALUE));
        assertThat(db.get(read.setTimestamp(retained), key)).isEqualTo(second);
        assertThat(db.get(read.setTimestamp(deleted), key)).isNull();
      }
    }
  }

  @Test
  public void invalidFullHistoryTimestampsReportNativeErrors() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath())) {
      db.increaseFullHistoryTsLow(null, encodeU64Ts(Long.MIN_VALUE));
      for (final byte[] invalid :
          new byte[][] {new byte[0], new byte[7], new byte[9], encodeU64Ts(10)}) {
        try {
          db.increaseFullHistoryTsLow(db.getDefaultColumnFamily(), invalid);
          fail("Expected an invalid full history timestamp to be rejected");
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
        }
      }
      assertThat(db.getFullHistoryTsLow(null)).isEqualTo(encodeU64Ts(Long.MIN_VALUE));
    }
    try (final Options options = new Options().setCreateIfMissing(true);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath())) {
      try {
        db.increaseFullHistoryTsLow(null, encodeU64Ts(10));
        fail("Expected a column family without timestamps to be rejected");
      } catch (final RocksDBException e) {
        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
      }
      try {
        db.getFullHistoryTsLow(null);
        fail("Expected a column family without timestamps to be rejected");
      } catch (final RocksDBException e) {
        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
      }
    }
  }

  @Test
  public void fullHistoryTsLowBuffersConsumeOnlySelectedInput() throws Exception {
    final byte[] defaultTs = {8, 0, 6, 5, 4, 3, 2, 1};
    final byte[] namedTs = {9, 0, 7, 6, 5, 4, 3, 2};
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions))) {
      for (final boolean direct : new boolean[] {false, true}) {
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          final String context = "direct=" + direct + ", named CF=" + (handle != null);
          final byte[] expected = handle == null ? defaultTs : namedTs;
          final ByteBuffer input = inputBuffer(expected, direct, 3).order(ByteOrder.BIG_ENDIAN);
          final byte[] original = bufferContents(input);
          db.increaseFullHistoryTsLow(handle, input);
          assertThat(input.position()).as(context).isEqualTo(11);
          assertThat(input.limit()).as(context).isEqualTo(11);
          assertThat(input.order()).as(context).isEqualTo(ByteOrder.BIG_ENDIAN);
          assertThat(bufferContents(input)).as(context).isEqualTo(original);
          assertThat(db.getFullHistoryTsLow(handle)).as(context).isEqualTo(expected);
        }
        assertThat(db.getFullHistoryTsLow(null)).as("direct=" + direct).isEqualTo(defaultTs);
        assertThat(db.getFullHistoryTsLow(cf)).as("direct=" + direct).isEqualTo(namedTs);
      }
      final byte[] next = {10, 0, 7, 6, 5, 4, 3, 2};
      final ByteBuffer readOnly =
          inputBuffer(next, true, 2).asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);
      final byte[] original = bufferContents(readOnly);
      db.increaseFullHistoryTsLow(cf, readOnly);
      assertThat(readOnly.position()).isEqualTo(10);
      assertThat(readOnly.limit()).isEqualTo(10);
      assertThat(readOnly.order()).isEqualTo(ByteOrder.LITTLE_ENDIAN);
      assertThat(bufferContents(readOnly)).isEqualTo(original);
      assertThat(db.getFullHistoryTsLow(cf)).isEqualTo(next);
      assertThat(db.getFullHistoryTsLow(null)).isEqualTo(defaultTs);
      final ByteBuffer readOnlyHeap = inputBuffer(next, false, 2).asReadOnlyBuffer();
      final byte[] heapOriginal = bufferContents(readOnlyHeap);
      assertThatThrownBy(() -> db.increaseFullHistoryTsLow(cf, readOnlyHeap))
          .isInstanceOf(UnsupportedOperationException.class);
      assertUnconsumed(readOnlyHeap, 2, 10);
      assertThat(bufferContents(readOnlyHeap)).isEqualTo(heapOriginal);
      assertThat(db.getFullHistoryTsLow(cf)).isEqualTo(next);
    }
  }

  @Test
  public void fullHistoryTsLowBufferInputRetainsStateOnNativeError() throws Exception {
    final byte[] initial = {8, 0, 6, 5, 4, 3, 2, 1};
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath())) {
      db.increaseFullHistoryTsLow(null, initial);
      for (final boolean direct : new boolean[] {false, true}) {
        for (final byte[] invalid :
            new byte[][] {new byte[0], new byte[7], {7, 0, 6, 5, 4, 3, 2, 1}}) {
          final String context = "direct=" + direct + ", timestamp=" + Arrays.toString(invalid);
          final ByteBuffer input = inputBuffer(invalid, direct, 3).order(ByteOrder.LITTLE_ENDIAN);
          final byte[] original = bufferContents(input);
          try {
            db.increaseFullHistoryTsLow(null, input);
            fail("Expected an invalid full history timestamp to be rejected: " + context);
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode()).as(context).isEqualTo(Status.Code.InvalidArgument);
          }
          assertThat(input.position()).as(context).isEqualTo(3);
          assertThat(input.limit()).as(context).isEqualTo(3 + invalid.length);
          assertThat(input.order()).as(context).isEqualTo(ByteOrder.LITTLE_ENDIAN);
          assertThat(bufferContents(input)).as(context).isEqualTo(original);
          assertThat(db.getFullHistoryTsLow(null)).as(context).isEqualTo(initial);
        }
      }
    }
  }

  @Test
  public void fullHistoryTsLowBuffersFillSelectedOutputAndReturnFullLength() throws Exception {
    final byte[] defaultTs = {8, 0, 6, 5, 4, 3, 2, 1};
    final byte[] namedTs = {9, 0, 7, 6, 5, 4, 3, 2};
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions))) {
      for (final boolean direct : new boolean[] {false, true}) {
        assertHistoryBufferResult(
            db, null, inputBuffer(new byte[8], direct, 2), new byte[0], "unset, direct=" + direct);
        final ByteBuffer empty = direct ? ByteBuffer.allocateDirect(0) : ByteBuffer.allocate(0);
        assertHistoryBufferResult(
            db, cf, empty, new byte[0], "unset, zero capacity, direct=" + direct);
      }
      db.increaseFullHistoryTsLow(null, defaultTs);
      db.increaseFullHistoryTsLow(cf, namedTs);
      for (final boolean direct : new boolean[] {false, true}) {
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          final byte[] expected = handle == null ? defaultTs : namedTs;
          final String context = "direct=" + direct + ", named CF=" + (handle != null);
          for (final int remaining : new int[] {8, 3, 0, 12}) {
            final ByteBuffer target =
                inputBuffer(new byte[remaining], direct, 2).order(ByteOrder.LITTLE_ENDIAN);
            assertHistoryBufferResult(
                db, handle, target, expected, context + ", remaining=" + remaining);
          }
          final ByteBuffer empty = direct ? ByteBuffer.allocateDirect(0) : ByteBuffer.allocate(0);
          assertHistoryBufferResult(db, handle, empty, expected, context + ", zero capacity");
        }
      }
    }
  }

  @Test
  public void fullHistoryTsLowBufferOutputRejectsReadOnlyAndPreservesNativeErrors()
      throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath())) {
      db.increaseFullHistoryTsLow(null, new byte[] {8, 0, 6, 5, 4, 3, 2, 1});
      for (final boolean direct : new boolean[] {false, true}) {
        final String context = "read-only, direct=" + direct;
        final ByteBuffer target =
            inputBuffer(new byte[8], direct, 2).asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);
        final byte[] original = bufferContents(target);
        assertThatThrownBy(() -> db.getFullHistoryTsLow(null, target))
            .as(context)
            .isInstanceOf(ReadOnlyBufferException.class);
        assertThat(target.position()).as(context).isEqualTo(2);
        assertThat(target.limit()).as(context).isEqualTo(10);
        assertThat(target.order()).as(context).isEqualTo(ByteOrder.LITTLE_ENDIAN);
        assertThat(bufferContents(target)).as(context).isEqualTo(original);
      }
    }
    try (final Options options = new Options().setCreateIfMissing(true);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath())) {
      for (final boolean direct : new boolean[] {false, true}) {
        final String context = "timestamps disabled, direct=" + direct;
        final ByteBuffer target =
            inputBuffer(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, direct, 2).order(ByteOrder.BIG_ENDIAN);
        final byte[] original = bufferContents(target);
        try {
          db.getFullHistoryTsLow(null, target);
          fail("Expected a column family without timestamps to be rejected: " + context);
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode()).as(context).isEqualTo(Status.Code.InvalidArgument);
        }
        assertThat(target.position()).as(context).isEqualTo(2);
        assertThat(target.limit()).as(context).isEqualTo(10);
        assertThat(target.order()).as(context).isEqualTo(ByteOrder.BIG_ENDIAN);
        assertThat(bufferContents(target)).as(context).isEqualTo(original);
      }
    }
  }

  @Test
  public void timestampedWriteOverloadsSelectColumnFamilyAndArrayRegions() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions();
        final Slice before = new Slice(new byte[] {9, 0, 0, 0, 0, 0, 0, 0});
        final Slice inserted = new Slice(new byte[] {10, 0, 0, 0, 0, 0, 0, 0});
        final Slice deleted = new Slice(new byte[] {20, 0, 0, 0, 0, 0, 0, 0});
        final ReadOptions read = new ReadOptions()) {
      for (int form = 0; form < 5; ++form) {
        final byte[] key = ("key-" + form).getBytes(UTF_8);
        final byte[] value = "default-value".getBytes(UTF_8);
        final byte[] cfValue = "named-value".getBytes(UTF_8);
        final byte[] timestamp = {10, 0, 0, 0, 0, 0, 0, 0};
        putByForm(db, null, write, form, key, timestamp, value);
        putByForm(db, cf, write, form, key, timestamp, cfValue);
        assertThat(db.get(read.setTimestamp(before), key))
            .as("put: form=%s, default CF before timestamp", form)
            .isNull();
        assertThat(db.get(cf, read, key))
            .as("put: form=%s, named CF before timestamp", form)
            .isNull();
        assertThat(db.get(read.setTimestamp(inserted), key))
            .as("put: form=%s, default CF at timestamp", form)
            .isEqualTo(value);
        assertThat(db.get(cf, read, key))
            .as("put: form=%s, named CF at timestamp", form)
            .isEqualTo(cfValue);
        timestamp[0] = 20;
        deleteByForm(db, null, write, form, key, timestamp);
        assertThat(db.get(read.setTimestamp(deleted), key))
            .as("delete default CF: form=%s, default CF at timestamp", form)
            .isNull();
        assertThat(db.get(cf, read, key))
            .as("delete default CF: form=%s, named CF unchanged", form)
            .isEqualTo(cfValue);
        deleteByForm(db, cf, write, form, key, timestamp);
        assertThat(db.get(cf, read, key))
            .as("delete named CF: form=%s, named CF at timestamp", form)
            .isNull();
        assertThat(db.get(read.setTimestamp(inserted), key))
            .as("after deletes: form=%s, default CF at put timestamp", form)
            .isEqualTo(value);
        assertThat(db.get(cf, read, key))
            .as("after deletes: form=%s, named CF at put timestamp", form)
            .isEqualTo(cfValue);
      }
    }
  }

  @Test
  public void longTimestampedWriteOverloadsSelectColumnFamilyAndArrayRegions() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions();
        final Slice before = new Slice(new byte[] {7, 7, 6, 5, 4, 3, 2, (byte) 0x81});
        final Slice inserted = new Slice(new byte[] {8, 7, 6, 5, 4, 3, 2, (byte) 0x81});
        final Slice deleted = new Slice(new byte[] {9, 8, 7, 6, 5, 4, 3, (byte) 0x92});
        final ReadOptions read = new ReadOptions()) {
      final byte[] value = "target-value".getBytes(UTF_8);
      final byte[] otherValue = "other-value".getBytes(UTF_8);
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        final ColumnFamilyHandle target = handle == null ? db.getDefaultColumnFamily() : handle;
        final ColumnFamilyHandle other = handle == null ? cf : db.getDefaultColumnFamily();
        for (final LongWriteVariant variant : longWriteVariants(db, handle, write)) {
          final String context = (handle == null ? "default CF, " : "named CF, ") + variant.name;
          final byte[] key = context.getBytes(UTF_8);
          db.put(other, key, new byte[] {8, 7, 6, 5, 4, 3, 2, (byte) 0x81}, otherValue);
          variant.put.apply(key, 0x8102030405060708L, value);
          assertThat(db.get(target, read.setTimestamp(before), key)).as(context).isNull();
          assertThat(db.get(target, read.setTimestamp(inserted), key)).as(context).isEqualTo(value);
          assertThat(db.get(other, read, key)).as(context + ", other CF").isEqualTo(otherValue);
          variant.delete.apply(key, 0x9203040506070809L);
          assertThat(db.get(target, read.setTimestamp(deleted), key)).as(context).isNull();
          assertThat(db.get(other, read, key)).as(context + ", other CF").isEqualTo(otherValue);
          assertThat(db.get(target, read.setTimestamp(inserted), key)).as(context).isEqualTo(value);
        }
      }
    }
  }

  @Test
  public void longTimestampedWriteOverloadsHonorWriteOptions() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions().setSync(true).setDisableWAL(true);
        final Slice ts = new Slice(new byte[] {20, 0, 0, 0, 0, 0, 0, 0});
        final ReadOptions read = new ReadOptions().setTimestamp(ts)) {
      final byte[] original = {3, 4};
      final byte[] cfOriginal = {5, 6};
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        for (final LongWriteVariant variant : longWriteVariants(db, handle, write)) {
          if (!variant.explicitOptions) {
            continue;
          }
          final String context = (handle == null ? "default CF, " : "named CF, ") + variant.name;
          final byte[] key = context.getBytes(UTF_8);
          db.put(key, 10, original);
          db.put(cf, key, 10, cfOriginal);
          try {
            variant.put.apply(key, 20, new byte[] {7});
            fail("Expected sync writes without WAL to be rejected: " + context);
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode()).as(context).isEqualTo(Status.Code.InvalidArgument);
          }
          assertThat(db.get(read, key)).as(context + ", default CF after put").isEqualTo(original);
          assertThat(db.get(cf, read, key))
              .as(context + ", named CF after put")
              .isEqualTo(cfOriginal);
          try {
            variant.delete.apply(key, 20);
            fail("Expected sync deletes without WAL to be rejected: " + context);
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode()).as(context).isEqualTo(Status.Code.InvalidArgument);
          }
          assertThat(db.get(read, key))
              .as(context + ", default CF after delete")
              .isEqualTo(original);
          assertThat(db.get(cf, read, key))
              .as(context + ", named CF after delete")
              .isEqualTo(cfOriginal);
        }
      }
    }
  }

  @Test
  public void timestampedWritesAcceptHeapBufferSlices() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions();
        final Slice ts = new Slice(new byte[] {10, 0, 0, 0, 0, 0, 0, 0});
        final Slice deleteTs = new Slice(new byte[] {20, 0, 0, 0, 0, 0, 0, 0});
        final ReadOptions read = new ReadOptions().setTimestamp(ts);
        final ReadOptions readAfterDelete = new ReadOptions().setTimestamp(deleteTs)) {
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        final byte[] expected = (handle == null ? "default" : "named").getBytes(UTF_8);
        final ByteBuffer key = inputBuffer("key".getBytes(UTF_8), false, 2);
        final ByteBuffer timestamp = inputBuffer(new byte[] {10, 0, 0, 0, 0, 0, 0, 0}, false, 3);
        final ByteBuffer value = inputBuffer(expected, false, 4);
        final byte[] keyBytes = key.array().clone();
        final byte[] timestampBytes = timestamp.array().clone();
        final byte[] valueBytes = value.array().clone();
        putBuffers(db, handle, write, key, timestamp, value);
        assertConsumed(key, 5);
        assertConsumed(timestamp, 11);
        assertConsumed(value, expected.length + 4);
        assertThat(key.array()).isEqualTo(keyBytes);
        assertThat(timestamp.array()).isEqualTo(timestampBytes);
        assertThat(value.array()).isEqualTo(valueBytes);
      }
      assertThat(db.get(read, "key".getBytes(UTF_8))).isEqualTo("default".getBytes(UTF_8));
      assertThat(db.get(cf, read, "key".getBytes(UTF_8))).isEqualTo("named".getBytes(UTF_8));
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        final String context = "delete: target=" + (handle == null ? "default" : "named");
        final ByteBuffer key = inputBuffer("key".getBytes(UTF_8), false, 2);
        final ByteBuffer timestamp = inputBuffer(new byte[] {20, 0, 0, 0, 0, 0, 0, 0}, false, 3);
        final byte[] keyBytes = key.array().clone();
        final byte[] timestampBytes = timestamp.array().clone();
        deleteBuffers(db, handle, write, key, timestamp);
        assertConsumed(key, 5);
        assertConsumed(timestamp, 11);
        assertThat(key.array()).as(context + ", key backing").isEqualTo(keyBytes);
        assertThat(timestamp.array()).as(context + ", timestamp backing").isEqualTo(timestampBytes);
        final byte[] expected = (handle == null ? "default" : "named").getBytes(UTF_8);
        if (handle == null) {
          assertThat(db.get(readAfterDelete, "key".getBytes(UTF_8))).as(context).isNull();
          assertThat(db.get(cf, readAfterDelete, "key".getBytes(UTF_8)))
              .as(context + ", named CF unchanged")
              .isEqualTo("named".getBytes(UTF_8));
          assertThat(db.get(read, "key".getBytes(UTF_8)))
              .as(context + ", history")
              .isEqualTo(expected);
        } else {
          assertThat(db.get(cf, readAfterDelete, "key".getBytes(UTF_8))).as(context).isNull();
          assertThat(db.get(cf, read, "key".getBytes(UTF_8)))
              .as(context + ", history")
              .isEqualTo(expected);
        }
      }
    }
  }

  @Test
  public void timestampedWriteOverloadsHonorWriteOptions() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions().setSync(true).setDisableWAL(true);
        final Slice ts = new Slice(new byte[] {20, 0, 0, 0, 0, 0, 0, 0});
        final ReadOptions read = new ReadOptions().setTimestamp(ts)) {
      final byte[] key = {1, 2};
      final byte[] timestamp = {10, 0, 0, 0, 0, 0, 0, 0};
      final byte[] original = {3, 4};
      db.put(key, timestamp, original);
      db.put(cf, key, timestamp, original);
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        final String target = handle == null ? "default CF" : "named CF";
        for (int form = 2; form < 5; ++form) {
          final String context = "target=" + target + ", form=" + form;
          try {
            putByForm(db, handle, write, form, key, timestamp, new byte[] {5});
            fail("Expected sync put without WAL to be rejected: " + context);
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode())
                .as("put: %s", context)
                .isEqualTo(Status.Code.InvalidArgument);
          }
          try {
            deleteByForm(db, handle, write, form, key, timestamp);
            fail("Expected sync delete without WAL to be rejected: " + context);
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode())
                .as("delete: %s", context)
                .isEqualTo(Status.Code.InvalidArgument);
          }
          assertThat(db.get(read, key))
              .as("%s, default CF unchanged after rejected put/delete", context)
              .isEqualTo(original);
          assertThat(db.get(cf, read, key))
              .as("%s, named CF unchanged after rejected put/delete", context)
              .isEqualTo(original);
        }
        final String bufferContext = "put: target=" + target + ", heap buffers";
        final ByteBuffer keyBuffer = inputBuffer(key, false, 2);
        final ByteBuffer timestampBuffer = inputBuffer(timestamp, false, 3);
        final ByteBuffer valueBuffer = inputBuffer(new byte[] {5}, false, 4);
        try {
          putBuffers(db, handle, write, keyBuffer, timestampBuffer, valueBuffer);
          fail("Expected sync put without WAL to be rejected: " + bufferContext);
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode())
              .as(bufferContext)
              .isEqualTo(Status.Code.InvalidArgument);
        }
        assertThat(keyBuffer.position()).as("%s, key position", bufferContext).isEqualTo(2);
        assertThat(keyBuffer.limit()).as("%s, key limit", bufferContext).isEqualTo(4);
        assertThat(timestampBuffer.position())
            .as("%s, timestamp position", bufferContext)
            .isEqualTo(3);
        assertThat(timestampBuffer.limit()).as("%s, timestamp limit", bufferContext).isEqualTo(11);
        assertThat(valueBuffer.position()).as("%s, value position", bufferContext).isEqualTo(4);
        assertThat(valueBuffer.limit()).as("%s, value limit", bufferContext).isEqualTo(5);
        final String deleteContext = "delete: target=" + target + ", heap buffers";
        try {
          deleteBuffers(db, handle, write, keyBuffer, timestampBuffer);
          fail("Expected sync delete without WAL to be rejected: " + deleteContext);
        } catch (final RocksDBException e) {
          assertThat(e.getStatus().getCode())
              .as(deleteContext)
              .isEqualTo(Status.Code.InvalidArgument);
        }
        assertThat(keyBuffer.position()).as("%s, key position", deleteContext).isEqualTo(2);
        assertThat(keyBuffer.limit()).as("%s, key limit", deleteContext).isEqualTo(4);
        assertThat(timestampBuffer.position())
            .as("%s, timestamp position", deleteContext)
            .isEqualTo(3);
        assertThat(timestampBuffer.limit()).as("%s, timestamp limit", deleteContext).isEqualTo(11);
        assertThat(db.get(read, key))
            .as("target=%s, default CF unchanged after heap put/delete", target)
            .isEqualTo(original);
        assertThat(db.get(cf, read, key))
            .as("target=%s, named CF unchanged after heap put/delete", target)
            .isEqualTo(original);
      }
    }
  }

  @Test
  public void timestampedArraySlicesRejectInvalidRegions() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions()) {
      final byte[] key = {1};
      final byte[] timestamp = {10, 0, 0, 0, 0, 0, 0, 0};
      final byte[] value = {2};
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        for (final WriteOptions opts : new WriteOptions[] {null, write}) {
          for (final int[] region :
              new int[][] {{-1, 1}, {0, -1}, {8, 1}, {1, Integer.MAX_VALUE}}) {
            assertThatThrownBy(()
                                   -> putSlice(db, handle, opts, key, region[0], region[1],
                                       timestamp, 0, 8, value, 0, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(()
                                   -> putSlice(db, handle, opts, key, 0, 1, timestamp, region[0],
                                       region[1], value, 0, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(()
                                   -> putSlice(db, handle, opts, key, 0, 1, timestamp, 0, 8, value,
                                       region[0], region[1]))
                .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(
                () -> deleteSlice(db, handle, opts, key, region[0], region[1], timestamp, 0, 8))
                .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(
                () -> deleteSlice(db, handle, opts, key, 0, 1, timestamp, region[0], region[1]))
                .isInstanceOf(IndexOutOfBoundsException.class);
          }
        }
      }
    }
  }

  @Test
  public void timestampedBuffersRetainPositionsOnNativeError() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("versions".getBytes(UTF_8), cfOptions));
        final WriteOptions write = new WriteOptions()) {
      for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
        for (final boolean direct : new boolean[] {false, true}) {
          final ByteBuffer key = inputBuffer(new byte[] {1, 2}, direct, 2);
          final ByteBuffer timestamp = inputBuffer(new byte[7], direct, 3);
          final ByteBuffer value = inputBuffer(new byte[] {3, 4}, direct, 4);
          try {
            putBuffers(db, handle, write, key, timestamp, value);
            fail("Expected an invalid timestamp to be rejected");
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
          }
          assertUnconsumed(key, 2, 4);
          assertUnconsumed(timestamp, 3, 10);
          assertUnconsumed(value, 4, 6);
          try {
            deleteBuffers(db, handle, write, key, timestamp);
            fail("Expected an invalid timestamp to be rejected");
          } catch (final RocksDBException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.InvalidArgument);
          }
          assertUnconsumed(key, 2, 4);
          assertUnconsumed(timestamp, 3, 10);
        }
      }
    }
  }

  @Test
  public void timestampedBuffersRejectUnsupportedBufferKindsWithoutConsuming() throws Exception {
    try (final Options options = new Options().setCreateIfMissing(true).setComparator(
             BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final RocksDB db = RocksDB.open(options, dbFolder.newFolder().getAbsolutePath());
        final WriteOptions write = new WriteOptions();
        final ColumnFamilyOptions cfOptions = new ColumnFamilyOptions().setComparator(
            BuiltinComparator.BYTEWISE_COMPARATOR_WITH_U64_TS);
        final ColumnFamilyHandle cf = db.createColumnFamily(
            new ColumnFamilyDescriptor("buffers".getBytes(UTF_8), cfOptions))) {
      for (int heapArgument = 0; heapArgument < 3; ++heapArgument) {
        final ByteBuffer key = inputBuffer(new byte[] {1}, heapArgument != 0, 2);
        final ByteBuffer timestamp =
            inputBuffer(new byte[] {10, 0, 0, 0, 0, 0, 0, 0}, heapArgument != 1, 3);
        final ByteBuffer value = inputBuffer(new byte[] {2}, heapArgument != 2, 4);
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          assertThatThrownBy(() -> {
            if (handle == null) {
              db.put(write, key, timestamp, value);
            } else {
              db.put(handle, write, key, timestamp, value);
            }
          })
              .as("heapArgument=%s, named=%s", heapArgument, handle != null)
              .isInstanceOf(RocksDBException.class)
              .hasMessage("ByteBuffer parameters must all be direct, or must all be indirect");
          assertUnconsumed(key, 2, 3);
          assertUnconsumed(timestamp, 3, 11);
          assertUnconsumed(value, 4, 5);
        }
      }
      for (int heapArgument = 0; heapArgument < 2; ++heapArgument) {
        final ByteBuffer key = inputBuffer(new byte[] {1}, heapArgument != 0, 2);
        final ByteBuffer timestamp =
            inputBuffer(new byte[] {10, 0, 0, 0, 0, 0, 0, 0}, heapArgument != 1, 3);
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          assertThatThrownBy(() -> deleteBuffers(db, handle, write, key, timestamp))
              .isInstanceOf(RocksDBException.class)
              .hasMessage("ByteBuffer parameters must all be direct, or must all be indirect");
        }
        assertUnconsumed(key, 2, 3);
        assertUnconsumed(timestamp, 3, 11);
      }
      for (int readOnlyArgument = 0; readOnlyArgument < 3; ++readOnlyArgument) {
        final ByteBuffer[] inputs = {inputBuffer(new byte[] {1}, false, 2),
            inputBuffer(encodeU64Ts(10), false, 3), inputBuffer(new byte[] {2}, false, 4)};
        inputs[readOnlyArgument] = inputs[readOnlyArgument].asReadOnlyBuffer();
        final ByteBuffer key = inputs[0];
        final ByteBuffer timestamp = inputs[1];
        final ByteBuffer value = inputs[2];
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          assertThatThrownBy(() -> {
            if (handle == null) {
              db.put(write, key, timestamp, value);
            } else {
              db.put(handle, write, key, timestamp, value);
            }
          })
              .as("readOnlyArgument=%s, named=%s", readOnlyArgument, handle != null)
              .isInstanceOf(UnsupportedOperationException.class);
          assertUnconsumed(key, 2, 3);
          assertUnconsumed(timestamp, 3, 11);
          assertUnconsumed(value, 4, 5);
        }
      }
      for (int readOnlyArgument = 0; readOnlyArgument < 2; ++readOnlyArgument) {
        final ByteBuffer[] inputs = {
            inputBuffer(new byte[] {1}, false, 2), inputBuffer(encodeU64Ts(10), false, 3)};
        inputs[readOnlyArgument] = inputs[readOnlyArgument].asReadOnlyBuffer();
        for (final ColumnFamilyHandle handle : new ColumnFamilyHandle[] {null, cf}) {
          assertThatThrownBy(() -> deleteBuffers(db, handle, write, inputs[0], inputs[1]))
              .as("readOnlyArgument=%s, named=%s", readOnlyArgument, handle != null)
              .isInstanceOf(UnsupportedOperationException.class);
          assertUnconsumed(inputs[0], 2, 3);
          assertUnconsumed(inputs[1], 3, 11);
        }
      }
    }
  }

  private static LongWriteVariant[] longWriteVariants(
      final RocksDB db, final ColumnFamilyHandle cf, final WriteOptions write) {
    if (cf == null) {
      return new LongWriteVariant[] {new LongWriteVariant("whole array", false,
                                         (key, timestamp, value)
                                             -> db.put(key, timestamp, value),
                                         (key, timestamp) -> db.delete(key, timestamp)),
          new LongWriteVariant("array region", false,
              (key, timestamp, value)
                  -> db.put(
                      padded(key, 1), 1, key.length, timestamp, padded(value, 3), 3, value.length),
              (key, timestamp) -> db.delete(padded(key, 1), 1, key.length, timestamp)),
          new LongWriteVariant("whole array with options", true,
              (key, timestamp, value)
                  -> db.put(write, key, timestamp, value),
              (key, timestamp) -> db.delete(write, key, timestamp)),
          new LongWriteVariant("array region with options", true,
              (key, timestamp, value)
                  -> db.put(write, padded(key, 1), 1, key.length, timestamp, padded(value, 3), 3,
                      value.length),
              (key, timestamp) -> db.delete(write, padded(key, 1), 1, key.length, timestamp))};
    }
    return new LongWriteVariant[] {new LongWriteVariant("whole array", false,
                                       (key, timestamp, value)
                                           -> db.put(cf, key, timestamp, value),
                                       (key, timestamp) -> db.delete(cf, key, timestamp)),
        new LongWriteVariant("array region", false,
            (key, timestamp, value)
                -> db.put(cf, padded(key, 1), 1, key.length, timestamp, padded(value, 3), 3,
                    value.length),
            (key, timestamp) -> db.delete(cf, padded(key, 1), 1, key.length, timestamp)),
        new LongWriteVariant("whole array with options", true,
            (key, timestamp, value)
                -> db.put(cf, write, key, timestamp, value),
            (key, timestamp) -> db.delete(cf, write, key, timestamp)),
        new LongWriteVariant("array region with options", true,
            (key, timestamp, value)
                -> db.put(cf, write, padded(key, 1), 1, key.length, timestamp, padded(value, 3), 3,
                    value.length),
            (key, timestamp) -> db.delete(cf, write, padded(key, 1), 1, key.length, timestamp))};
  }

  @FunctionalInterface
  private interface LongPut {
    void apply(byte[] key, long timestamp, byte[] value) throws RocksDBException;
  }

  @FunctionalInterface
  private interface LongDelete {
    void apply(byte[] key, long timestamp) throws RocksDBException;
  }

  private static final class LongWriteVariant {
    private final String name;
    private final boolean explicitOptions;
    private final LongPut put;
    private final LongDelete delete;

    private LongWriteVariant(final String name, final boolean explicitOptions, final LongPut put,
        final LongDelete delete) {
      this.name = name;
      this.explicitOptions = explicitOptions;
      this.put = put;
      this.delete = delete;
    }
  }

  private static void putByForm(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final int form, final byte[] key, final byte[] timestamp,
      final byte[] value) throws RocksDBException {
    switch (form) {
      case 0:
        if (cf == null) {
          db.put(key, timestamp, value);
        } else {
          db.put(cf, key, timestamp, value);
        }
        break;
      case 1:
      case 3:
        putSlice(db, cf, form == 1 ? null : write, padded(key, 1), 1, key.length,
            padded(timestamp, 2), 2, timestamp.length, padded(value, 3), 3, value.length);
        break;
      case 2:
        if (cf == null) {
          db.put(write, key, timestamp, value);
        } else {
          db.put(cf, write, key, timestamp, value);
        }
        break;
      case 4:
        final String context =
            "put: target=" + (cf == null ? "default CF" : "named CF") + ", form=" + form;
        final ByteBuffer keyBuffer = inputBuffer(key, true, 2);
        final ByteBuffer timestampBuffer = inputBuffer(timestamp, true, 3);
        final ByteBuffer valueBuffer = inputBuffer(value, true, 4);
        putBuffers(db, cf, write, keyBuffer, timestampBuffer, valueBuffer);
        assertThat(keyBuffer.position()).as("%s, key position", context).isEqualTo(key.length + 2);
        assertThat(keyBuffer.limit()).as("%s, key limit", context).isEqualTo(key.length + 2);
        assertThat(timestampBuffer.position())
            .as("%s, timestamp position", context)
            .isEqualTo(timestamp.length + 3);
        assertThat(timestampBuffer.limit())
            .as("%s, timestamp limit", context)
            .isEqualTo(timestamp.length + 3);
        assertThat(valueBuffer.position())
            .as("%s, value position", context)
            .isEqualTo(value.length + 4);
        assertThat(valueBuffer.limit()).as("%s, value limit", context).isEqualTo(value.length + 4);
        break;
      default:
        throw new AssertionError(form);
    }
  }

  private static void deleteByForm(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final int form, final byte[] key, final byte[] timestamp)
      throws RocksDBException {
    switch (form) {
      case 0:
        if (cf == null) {
          db.delete(key, timestamp);
        } else {
          db.delete(cf, key, timestamp);
        }
        break;
      case 1:
      case 3:
        deleteSlice(db, cf, form == 1 ? null : write, padded(key, 1), 1, key.length,
            padded(timestamp, 2), 2, timestamp.length);
        break;
      case 2:
        if (cf == null) {
          db.delete(write, key, timestamp);
        } else {
          db.delete(cf, write, key, timestamp);
        }
        break;
      case 4:
        final String context =
            "delete: target=" + (cf == null ? "default CF" : "named CF") + ", form=" + form;
        final ByteBuffer keyBuffer = inputBuffer(key, true, 2);
        final ByteBuffer timestampBuffer = inputBuffer(timestamp, true, 3);
        deleteBuffers(db, cf, write, keyBuffer, timestampBuffer);
        assertThat(keyBuffer.position()).as("%s, key position", context).isEqualTo(key.length + 2);
        assertThat(keyBuffer.limit()).as("%s, key limit", context).isEqualTo(key.length + 2);
        assertThat(timestampBuffer.position())
            .as("%s, timestamp position", context)
            .isEqualTo(timestamp.length + 3);
        assertThat(timestampBuffer.limit())
            .as("%s, timestamp limit", context)
            .isEqualTo(timestamp.length + 3);
        break;
      default:
        throw new AssertionError(form);
    }
  }

  private static void putSlice(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final byte[] key, final int keyOffset, final int keyLength,
      final byte[] timestamp, final int timestampOffset, final int timestampLength,
      final byte[] value, final int valueOffset, final int valueLength) throws RocksDBException {
    if (cf == null) {
      if (write == null) {
        db.put(key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength, value,
            valueOffset, valueLength);
      } else {
        db.put(write, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength, value,
            valueOffset, valueLength);
      }
    } else if (write == null) {
      db.put(cf, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength, value,
          valueOffset, valueLength);
    } else {
      db.put(cf, write, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength,
          value, valueOffset, valueLength);
    }
  }

  private static void putBuffers(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final ByteBuffer key, final ByteBuffer timestamp,
      final ByteBuffer value) throws RocksDBException {
    if (cf == null) {
      db.put(write, key, timestamp, value);
    } else {
      db.put(cf, write, key, timestamp, value);
    }
  }

  private static void deleteSlice(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final byte[] key, final int keyOffset, final int keyLength,
      final byte[] timestamp, final int timestampOffset, final int timestampLength)
      throws RocksDBException {
    if (cf == null) {
      if (write == null) {
        db.delete(key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength);
      } else {
        db.delete(write, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength);
      }
    } else if (write == null) {
      db.delete(cf, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength);
    } else {
      db.delete(cf, write, key, keyOffset, keyLength, timestamp, timestampOffset, timestampLength);
    }
  }

  private static void deleteBuffers(final RocksDB db, final ColumnFamilyHandle cf,
      final WriteOptions write, final ByteBuffer key, final ByteBuffer timestamp)
      throws RocksDBException {
    if (cf == null) {
      db.delete(write, key, timestamp);
    } else {
      db.delete(cf, write, key, timestamp);
    }
  }

  private static byte[] padded(final byte[] data, final int offset) {
    final byte[] result = new byte[data.length + offset + 3];
    Arrays.fill(result, (byte) 0x5a);
    System.arraycopy(data, 0, result, offset, data.length);
    return result;
  }

  private static ByteBuffer inputBuffer(
      final byte[] data, final boolean direct, final int position) {
    final ByteBuffer buffer;
    if (direct) {
      buffer = ByteBuffer.allocateDirect(data.length + position + 3);
      buffer.put(padded(data, position));
    } else {
      final int arrayOffset = position + 1;
      final byte[] backing = padded(data, arrayOffset + position);
      final ByteBuffer parent = ByteBuffer.wrap(backing);
      parent.position(arrayOffset);
      buffer = parent.slice();
    }
    buffer.position(position);
    buffer.limit(data.length + position);
    return buffer;
  }

  private static byte[] bufferContents(final ByteBuffer buffer) {
    if (buffer.hasArray()) {
      return buffer.array().clone();
    }
    final ByteBuffer copy = buffer.duplicate();
    copy.clear();
    final byte[] contents = new byte[copy.remaining()];
    copy.get(contents);
    return contents;
  }

  private static void assertHistoryBufferResult(final RocksDB db, final ColumnFamilyHandle cf,
      final ByteBuffer target, final byte[] expected, final String context)
      throws RocksDBException {
    final int position = target.position();
    final int copied = Math.min(expected.length, target.remaining());
    final ByteOrder order = target.order();
    final byte[] expectedContents = bufferContents(target);
    final int offset = target.hasArray() ? target.arrayOffset() + position : position;
    System.arraycopy(expected, 0, expectedContents, offset, copied);
    assertThat(db.getFullHistoryTsLow(cf, target)).as(context).isEqualTo(expected.length);
    assertThat(target.position()).as(context).isEqualTo(position);
    assertThat(target.limit()).as(context).isEqualTo(position + copied);
    assertThat(target.order()).as(context).isEqualTo(order);
    assertThat(bufferContents(target)).as(context).isEqualTo(expectedContents);
  }

  private static void assertConsumed(final ByteBuffer buffer, final int limit) {
    assertThat(buffer.position()).isEqualTo(limit);
    assertThat(buffer.limit()).isEqualTo(limit);
  }

  private static void assertUnconsumed(
      final ByteBuffer buffer, final int position, final int limit) {
    assertThat(buffer.position()).isEqualTo(position);
    assertThat(buffer.limit()).isEqualTo(limit);
  }

  private static void assertHistory(final RocksDB db, final ColumnFamilyHandle cf, final byte[] key,
      final byte[] first, final byte[] second) throws RocksDBException {
    try (final Slice before = new Slice(encodeU64Ts(9));
        final Slice initial = new Slice(encodeU64Ts(10));
        final Slice updated = new Slice(encodeU64Ts(Long.MIN_VALUE));
        final Slice deleted = new Slice(encodeU64Ts(-1L));
        final ReadOptions read = new ReadOptions()) {
      assertThat(db.get(cf, read.setTimestamp(before), key)).isNull();
      assertThat(db.get(cf, read.setTimestamp(initial), key)).isEqualTo(first);
      assertThat(db.get(cf, read.setTimestamp(updated), key)).isEqualTo(second);
      assertThat(db.get(cf, read.setTimestamp(deleted), key)).isNull();
    }
  }
}
