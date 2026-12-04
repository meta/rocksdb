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

public class RocksFFMWriteBatchTest {
  @Rule public TemporaryFolder dbFolder = new TemporaryFolder();

  static String dbPath;

  @Before
  public void setup() throws IOException {
    dbPath = dbFolder.newFolder().getAbsolutePath();
  }

  @Test
  public void readWriteRead() throws RocksFFMException {
    try (Arena arena = Arena.ofConfined()) {
      try (RocksdbOptions rocksdbOptions = new RocksdbOptions()) {
        rocksdbOptions.setCreateIfMissing((byte) 1);
        try (var db = RocksFFM.configureDB(arena).open(rocksdbOptions, dbPath)) {
          try (RocksdbWriteoptions writeoptions = new RocksdbWriteoptions()) {
            var putter = db.put();
            putter.put(writeoptions, segmentOf(arena, "key2"), segmentOf(arena, "value2"));
            putter.put(writeoptions, segmentOf(arena, "key4"), segmentOf(arena, "value4"));
          }

          try (WriteBatch writeBatch = db.writeBatch()) {
            writeBatch.put(segmentOf(arena, "key3"), segmentOf(arena, "value3"));
            writeBatch.put(segmentOf(arena, "key5"), segmentOf(arena, "value5"));
          }

          try (WriteBatch writeBatch = db.writeBatch();
              RocksdbWriteoptions writeoptions = new RocksdbWriteoptions()) {
            writeBatch.put(segmentOf(arena, "key7"), segmentOf(arena, "value7"));
            writeBatch.put(segmentOf(arena, "key9"), segmentOf(arena, "value9"));
            writeBatch.write(writeoptions);
          }

          try (RocksdbReadoptions readOptions = new RocksdbReadoptions()) {
            var getter = db.get();
            assertThat(stringOf(getter.get(readOptions, segmentOf(arena, "key2"))))
                .isEqualTo("value2");
            assertThat(stringOf(getter.get(readOptions, segmentOf(arena, "key4"))))
                .isEqualTo("value4");

            assertThat(getter.get(readOptions, segmentOf(arena, "key3"))).isNull();
            assertThat(getter.get(readOptions, segmentOf(arena, "key5"))).isNull();

            assertThat(stringOf(getter.get(readOptions, segmentOf(arena, "key7"))))
                .isEqualTo("value7");
            assertThat(stringOf(getter.get(readOptions, segmentOf(arena, "key9"))))
                .isEqualTo("value9");
          }
        }
      }
    }
  }
}
