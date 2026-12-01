package org.rocksdb.ffm;

import static java.lang.foreign.MemorySegment.NULL;
import static org.rocksdb.ffm.RocksFFMException.throwOnError;
import static org.rocksdb.ffm.util.FFMSegment.dereference;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;

final class GetterImpl extends DBContext implements Getter {
  GetterImpl(SegmentAllocator allocator, DisposalFrame disposal, MemorySegment db) {
    super(allocator, disposal, db);
  }

  @Override
  public MemorySegment get(RocksdbReadoptions readOptions, MemorySegment key)
      throws RocksFFMException {
    MemorySegment valueLength = allocator.allocateFrom(ValueLayout.JAVA_LONG, 0L);
    MemorySegment error = allocator.allocateFrom(ValueLayout.ADDRESS, NULL);
    MemorySegment value = rocksdb_c_api.rocksdb_get(
        db, readOptions.nativeSegment(), key, key.byteSize(), valueLength, error);
    throwOnError(error, message -> String.format("rocksdb_get() %s", message));
    return dereference(value, valueLength);
  }

  @Override
  public MemorySegment get(RocksdbReadoptions readOptions, ColumnFamilyHandle columnFamilyHandle,
      MemorySegment key) throws RocksFFMException {
    MemorySegment valueLength = allocator.allocateFrom(ValueLayout.JAVA_LONG, 0L);
    MemorySegment error = allocator.allocateFrom(ValueLayout.ADDRESS, NULL);
    MemorySegment value = rocksdb_c_api.rocksdb_get_cf(db, readOptions.nativeSegment(),
        columnFamilyHandle.nativeSegment(), key, key.byteSize(), valueLength, error);
    throwOnError(error, message -> String.format("rocksdb_get() %s", message));
    return dereference(value, valueLength);
  }
}
