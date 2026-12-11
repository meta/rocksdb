package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;

public interface Putter {
  void put(WriteOptions writeoptions, MemorySegment key, MemorySegment value)
      throws RocksFFMException;
  void put(WriteOptions writeoptions, ColumnFamilyHandle columnFamilyHandle, MemorySegment key,
      MemorySegment value) throws RocksFFMException;
}
