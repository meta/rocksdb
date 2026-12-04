package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;

import static java.lang.foreign.MemorySegment.NULL;
import static org.rocksdb.ffm.RocksFFMException.throwOnError;

public final class WriteBatchImpl extends DBContext implements WriteBatch {
  private MemorySegment wb;

  WriteBatchImpl(SegmentAllocator allocator, DisposalFrame disposal, MemorySegment db)
      throws RocksFFMException {
    super(allocator, disposal, db);
    wb = rocksdb_c_api.rocksdb_writebatch_create();
    if (wb == null || wb.equals(MemorySegment.NULL)) {
      throw new RocksFFMException("RocksDB could not create new write batch");
    }
  }

  @Override
  public void put(MemorySegment key, MemorySegment value) {
    rocksdb_c_api.rocksdb_writebatch_put(wb, key, key.byteSize(), value, value.byteSize());
  }

  @Override
  public void put(ColumnFamilyHandle columnFamilyHandle, MemorySegment key, MemorySegment value) {
    rocksdb_c_api.rocksdb_writebatch_put_cf(
        wb, columnFamilyHandle.nativeSegment(), key, key.byteSize(), value, value.byteSize());
  }

  @Override
  public void clear() {
    rocksdb_c_api.rocksdb_writebatch_clear(wb);
  }

  @Override
  public void destroy() {
    if (wb != null && !wb.equals(MemorySegment.NULL)) {
      rocksdb_c_api.rocksdb_writebatch_destroy(wb);
    }
    wb = NULL;
  }

  @Override
  public void write(RocksdbWriteoptions writeoptions) throws RocksFFMException {
    MemorySegment errptr = allocator.allocateFrom(ValueLayout.ADDRESS, NULL);
    rocksdb_c_api.rocksdb_write(db, writeoptions.nativeSegment(), wb, errptr);
    throwOnError(errptr);
  }

  @Override
  public void close() {
    destroy();
  }
}
