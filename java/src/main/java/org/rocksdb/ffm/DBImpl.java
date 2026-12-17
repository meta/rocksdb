package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;

final class DBImpl extends DBContext implements DB {
  DBImpl(SegmentAllocator allocator, DisposalFrame disposal, MemorySegment db) {
    super(allocator, disposal, db);
  }

  @Override
  public Getter get() {
    return new GetterImpl(allocator, disposal, db);
  }

  @Override
  public Getter get(SegmentAllocator allocator) {
    return new GetterImpl(allocator, disposal, db);
  }

  @Override
  public Putter put() {
    return new PutterImpl(allocator, disposal, db);
  }

  @Override
  public Putter put(SegmentAllocator allocator) {
    return new PutterImpl(allocator, disposal, db);
  }

  @Override
  public MultiGetter multiGet() {
    return new MultiGetter(allocator, disposal, db);
  }

  /**
   * A multi-getter, but override the DB's allocator for allocations when performing the {@code
   * }multiGet()}
   *
   * @param allocator to be used by the multi-getter, in place of the DB's allocator
   * @return
   */
  @Override
  public MultiGetter multiGet(SegmentAllocator allocator) {
    return new MultiGetter(allocator, disposal, db);
  }

  @Override
  public MultiGetter multiGet(SegmentAllocator allocator, DisposalFrame disposal) {
    return new MultiGetter(allocator, disposal, db);
  }

  @Override
  public ColumnFamily columnFamily() {
    return new ColumnFamilyImpl(allocator, disposal, db);
  }

  @Override
  public ColumnFamily columnFamily(SegmentAllocator allocator) {
    return new ColumnFamilyImpl(allocator, disposal, db);
  }

  @Override
  public WriteBatch writeBatch() throws RocksFFMException {
    return new WriteBatchImpl(allocator, disposal, db);
  }

  @Override
  public WriteBatch writeBatch(SegmentAllocator allocator) throws RocksFFMException {
    return new WriteBatchImpl(allocator, disposal, db);
  }

  @Override
  public WriteBatch writeBatch(SegmentAllocator allocator, DisposalFrame disposal)
      throws RocksFFMException {
    return new WriteBatchImpl(allocator, disposal, db);
  }

  /**
   * Close the database
   *
   * As the "top level" object, the database has its own {@code DisposalFrame},
   * which it closes, to tidy up all resources associated with that frame.
   */
  @Override
  public void close() {
    disposal.close();
    rocksdb_c_api_2.rocksdb_close(db);
  }
}
