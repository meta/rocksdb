package org.rocksdb.ffm;

import java.lang.foreign.SegmentAllocator;

public interface DB extends AutoCloseable {
  Getter get();

  Getter get(SegmentAllocator allocator);

  Putter put();

  Putter put(SegmentAllocator allocator);

  MultiGetter multiGet();

  MultiGetter multiGet(SegmentAllocator allocator);

  MultiGetter multiGet(SegmentAllocator allocator, DisposalFrame disposal);

  ColumnFamily columnFamily();

  ColumnFamily columnFamily(SegmentAllocator allocator);

  WriteBatch writeBatch() throws RocksFFMException;

  WriteBatch writeBatch(SegmentAllocator allocator) throws RocksFFMException;

  WriteBatch writeBatch(SegmentAllocator allocator, DisposalFrame disposal)
      throws RocksFFMException;

  @Override void close();
}
