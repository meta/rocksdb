package org.rocksdb.ffm;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.RocksDB;

public class RocksFFMHelperJNI {
  void createDB(String db_path, Map<String, String> entries) {
    try (final org.rocksdb.RocksDB db = org.rocksdb.RocksDB.open(db_path)) {
      for (Map.Entry<String, String> entry : entries.entrySet()) {
        db.put(entry.getKey().getBytes(StandardCharsets.UTF_8),
            entry.getValue().getBytes(StandardCharsets.UTF_8));
      }
    } catch (org.rocksdb.RocksDBException e) {
      throw new RuntimeException(e);
    }
  }

  void createCF(String db_path, String cf_name) {
    try (final org.rocksdb.Options options = new org.rocksdb.Options()) {
      options.setCreateIfMissing(true);
      try (final RocksDB db = RocksDB.open(options, db_path)) {
        // create column family
        try (final org.rocksdb.ColumnFamilyHandle columnFamilyHandle =
                 db.createColumnFamily(new ColumnFamilyDescriptor(
                     cf_name.getBytes(), new org.rocksdb.ColumnFamilyOptions()))) {
          assert (columnFamilyHandle != null);
        }
      } catch (org.rocksdb.RocksDBException e) {
        throw new RuntimeException(e);
      }
    }
  }
}
