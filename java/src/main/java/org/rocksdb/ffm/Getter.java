package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;

public interface Getter {
  MemorySegment get(ReadOptions readOptions, MemorySegment key) throws RocksFFMException;
  MemorySegment get(ReadOptions readOptions, ColumnFamilyHandle columnFamilyHandle,
      MemorySegment key) throws RocksFFMException;
}
