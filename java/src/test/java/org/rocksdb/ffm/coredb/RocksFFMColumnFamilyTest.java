package org.rocksdb.ffm.coredb;

import static org.assertj.core.api.Java6Assertions.assertThat;
import static org.rocksdb.ffm.util.FFMSegment.segmentOf;
import static org.rocksdb.ffm.util.FFMSegment.stringOf;

import java.io.IOException;
import java.lang.foreign.Arena;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.ffm.*;

public class RocksFFMColumnFamilyTest {
  @Rule public TemporaryFolder dbFolder = new TemporaryFolder();

  static String dbPath;

  @Before
  public void setup() throws IOException {
    dbPath = dbFolder.newFolder().getAbsolutePath();
  }

  @Test
  public void readEmptyNewColumnFamily() throws RocksFFMException {
    try (Arena arena = Arena.ofConfined()) {
      try (DBOptions rocksdbOptions = new DBOptions()) {
        rocksdbOptions.setCreateIfMissing((byte) 1);
        try (var db = RocksFFM.configureDB(arena).open(rocksdbOptions, dbPath)) {
          try (WriteOptions writeoptions = new WriteOptions()) {
            var putter = db.put();
            putter.put(writeoptions, segmentOf(arena, "key2"), segmentOf(arena, "value2"));
            putter.put(writeoptions, segmentOf(arena, "key4"), segmentOf(arena, "value4"));
          }

          try (ColumnFamilyOptions columnFamilyOptions = new ColumnFamilyOptions()) {
            try (ColumnFamilyHandle cf2 =
                     db.columnFamily().createColumnFamily("CF2", columnFamilyOptions)) {
              try (WriteOptions writeoptions = new WriteOptions()) {
                var putter = db.put();
                putter.put(writeoptions, cf2, segmentOf(arena, "key3"), segmentOf(arena, "value3"));
                putter.put(writeoptions, cf2, segmentOf(arena, "key5"), segmentOf(arena, "value5"));
              }

              try (ReadOptions readoptions = new ReadOptions()) {
                var getter = db.get();
                assertThat(getter.get(readoptions, segmentOf(arena, "key1"))).isNull();
                assertThat(stringOf(getter.get(readoptions, segmentOf(arena, "key2"))))
                    .isEqualTo("value2");
                assertThat(getter.get(readoptions, segmentOf(arena, "key3"))).isNull();
                assertThat(stringOf(getter.get(readoptions, segmentOf(arena, "key4"))))
                    .isEqualTo("value4");
                assertThat(getter.get(readoptions, segmentOf(arena, "key5"))).isNull();
              }

              try (ReadOptions readoptions = new ReadOptions()) {
                var getter = db.get();
                assertThat(getter.get(readoptions, cf2, segmentOf(arena, "key1"))).isNull();
                assertThat(getter.get(readoptions, cf2, segmentOf(arena, "key2"))).isNull();
                assertThat(stringOf(getter.get(readoptions, cf2, segmentOf(arena, "key3"))))
                    .isEqualTo("value3");
                assertThat(getter.get(readoptions, cf2, segmentOf(arena, "key4"))).isNull();
              }
            }
          }
        }
      }
    }
  }

  /**
   * TODO (AP) We should allow stuff like this generally -
   * @throws RocksFFMException
   */
  @Test
  public void doubleClose() throws RocksFFMException {
    try (Arena arena = Arena.ofConfined()) {
      try (DBOptions rocksdbOptions = new DBOptions()) {
        rocksdbOptions.setCreateIfMissing((byte) 1);
        try (var db = RocksFFM.configureDB(arena).open(rocksdbOptions, dbPath)) {
          try (WriteOptions writeoptions = new WriteOptions()) {
            var putter = db.put();
            putter.put(writeoptions, segmentOf(arena, "key2"), segmentOf(arena, "value2"));
            putter.put(writeoptions, segmentOf(arena, "key4"), segmentOf(arena, "value4"));
          }

          try (ColumnFamilyOptions columnFamilyOptions = new ColumnFamilyOptions()) {
            try (ColumnFamilyHandle cf2 =
                     db.columnFamily().createColumnFamily("CF2", columnFamilyOptions)) {
              // TODO (AP) - this crashes as expected - we have not done anything to wrap double
              // close.
              // TODO (AP) - Java users should be protected from such issues..
              cf2.close();
            }
          }
        }
      }
    }
  }
}