package org.rocksdb.ffm;

import static java.lang.foreign.MemorySegment.NULL;
import static org.rocksdb.ffm.RocksFFMException.throwOnError;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;

final class PutterImpl extends DBContext implements Putter {
  PutterImpl(SegmentAllocator allocator, DisposalFrame disposal, MemorySegment db) {
    super(allocator, disposal, db);
  }

  @Override
  public void put(RocksdbWriteoptions writeOptions, MemorySegment key, MemorySegment value)
      throws RocksFFMException {
    MemorySegment error = allocator.allocateFrom(ValueLayout.ADDRESS, NULL);
    rocksdb_c_api.rocksdb_put(
        db, writeOptions.nativeSegment(), key, key.byteSize(), value, value.byteSize(), error);
    throwOnError(error, message -> String.format("rocksdb_get() %s", message));
  }

  @Override
  public void put(RocksdbWriteoptions writeoptions, ColumnFamilyHandle columnFamilyHandle,
      MemorySegment key, MemorySegment value) throws RocksFFMException {
    MemorySegment error = allocator.allocateFrom(ValueLayout.ADDRESS, NULL);
    rocksdb_c_api.rocksdb_put_cf(db, writeoptions.nativeSegment(),
        columnFamilyHandle.nativeSegment(), key, key.byteSize(), value, value.byteSize(), error);
    throwOnError(error, message -> String.format("rocksdb_get() %s", message));
  }
}
