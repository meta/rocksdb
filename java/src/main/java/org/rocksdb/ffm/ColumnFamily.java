package org.rocksdb.ffm;

import java.lang.foreign.MemorySegment;

public interface ColumnFamily {
  ColumnFamilyHandle defaultFamilyHandle();

  ColumnFamilyHandle createColumnFamily(
      String columnFamilyName, ColumnFamilyOptions columnFamilyOptions) throws RocksFFMException;

  static ColumnFamilyHandle defaultFamilyHandle(MemorySegment db) {
    return new ColumnFamilyHandle(rocksdb_c_api.rocksdb_get_default_column_family_handle(db));
  }
}
