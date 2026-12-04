package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;

public interface WriteBatch extends AutoCloseable {
  void put(MemorySegment key, MemorySegment value);

  void put(ColumnFamilyHandle columnFamilyHandle, MemorySegment key, MemorySegment value);

  void clear();

  void destroy();

  @Override void close();

  void write(RocksdbWriteoptions writeoptions) throws RocksFFMException;
}
