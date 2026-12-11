package org.rocksdb.ffm;

public interface DBSpec {
  DB open(String path) throws RocksFFMException;

  DB open(DBOptions options, String path) throws RocksFFMException;
}
