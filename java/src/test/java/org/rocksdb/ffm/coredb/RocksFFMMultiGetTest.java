package org.rocksdb.ffm.coredb;

import static org.assertj.core.api.Java6Assertions.assertThat;
import static org.rocksdb.ffm.util.FFMSegment.segmentOf;
import static org.rocksdb.ffm.util.FFMSegment.stringOf;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.rocksdb.ffm.*;

public class RocksFFMMultiGetTest {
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

          ColumnFamilyHandle defaultColumnFamilyHandle = db.columnFamily().defaultFamilyHandle();

          List<String> keys = List.of("key1", "key2", "key3", "key4", "key5");
          try (RocksdbReadoptions readoptions = new RocksdbReadoptions()) {
            var result = db.multiGet().get(readoptions, defaultColumnFamilyHandle, keys, false);
            assertThat(result.getCount()).isEqualTo(5);
            assertThat(result.getValue(0)).isEqualTo(MemorySegment.NULL);
            assertThat(stringOf(result.getValue(1))).isEqualTo("value2");
            assertThat(result.getValue(2)).isEqualTo(MemorySegment.NULL);
            assertThat(stringOf(result.getValue(3))).isEqualTo("value4");
            assertThat(result.getValue(4)).isEqualTo(MemorySegment.NULL);

            for (int i = 0; i < keys.size(); i++) {
              assertThat(result.isError(i)).isFalse();
            }

            for (int i = 0; i < keys.size(); i++) {
              assertThat(result.getError(i)).isEqualTo(null);
            }
          }
        }
      }
    }
  }

  private final static int DISPOSE_REPEATS = 10000;
  private final static int DISPOSE_NOT_FOUND_COUNT = 5;
  private final static int MULTIGET_REPEATS = 100000;
  private final static String VALUE_CONTENT = """
      Now is the winter of our discontent,
      made glorious summer by this Son of York!
      """;

  @Test
  public void readWriteDispose() throws RocksFFMException {
    try (Arena arena = Arena.ofConfined()) {
      try (RocksdbOptions rocksdbOptions = new RocksdbOptions()) {
        rocksdbOptions.setCreateIfMissing((byte) 1);
        try (var db = RocksFFM.configureDB(arena).open(rocksdbOptions, dbPath)) {
          try (Arena writeArena = Arena.ofConfined()) {
            try (RocksdbWriteoptions writeoptions = new RocksdbWriteoptions()) {
              var putter = db.put();
              for (int i = 0; i < DISPOSE_REPEATS; i++) {
                putter.put(writeoptions, segmentOf(writeArena, "key" + i),
                    segmentOf(writeArena, String.format("%s%d%s", "value", i, VALUE_CONTENT)));
              }
            }
          }

          ColumnFamilyHandle defaultColumnFamilyHandle = db.columnFamily().defaultFamilyHandle();

          List<String> keys = new ArrayList<>(DISPOSE_REPEATS);
          for (int i = 0; i < DISPOSE_REPEATS + DISPOSE_NOT_FOUND_COUNT; i++) keys.add("key" + i);

          for (int j = 0; j < MULTIGET_REPEATS; j++) {
            System.err.println(j);
            try (RocksdbReadoptions readoptions = new RocksdbReadoptions();
                Arena nestedArena = Arena.ofConfined();
                DisposalFrame disposal = new DisposalFrame()) {
              // this no longer runs out of resources, because of the nested arena and the disposal,
              // which release their segments / pinned slices at the end of each iteration
              var result = db.multiGet(nestedArena, disposal)
                               .get(readoptions, defaultColumnFamilyHandle, keys, false);
              // The version in which the {@code multiGet} doesn't get its own arena, and disposal,
              // exhausts the RocksDB cache var result = db.multiGet().get(readoptions,
              // defaultColumnFamilyHandle, keys, false);;
              assertThat(result.getCount()).isEqualTo(DISPOSE_REPEATS + DISPOSE_NOT_FOUND_COUNT);
              for (int i = 0; i < keys.size(); i++) {
                assertThat(result.isError(i)).isFalse();
                if (i < DISPOSE_REPEATS) {
                  assertThat(stringOf(result.getValue(i)))
                      .isEqualTo(String.format("%s%d%s", "value", i, VALUE_CONTENT));
                } else {
                  assertThat(result.getValue(i)).isEqualTo(MemorySegment.NULL);
                }
              }
            }
          }
        }
      }
    }
  }

  @Test
  public void readWriteNewColumnFamily() throws RocksFFMException {
    try (Arena arena = Arena.ofConfined()) {
      try (RocksdbOptions rocksdbOptions = new RocksdbOptions()) {
        rocksdbOptions.setCreateIfMissing((byte) 1);
        try (var db = RocksFFM.configureDB(arena).open(rocksdbOptions, dbPath)) {
          try (RocksdbWriteoptions writeoptions = new RocksdbWriteoptions()) {
            var putter = db.put();
            putter.put(writeoptions, segmentOf(arena, "key2"), segmentOf(arena, "value2"));
            putter.put(writeoptions, segmentOf(arena, "key4"), segmentOf(arena, "value4"));
          }

          try (RocksdbOptions columnFamilyOptions = new RocksdbOptions()) {
            try (ColumnFamilyHandle cf2 =
                     db.columnFamily().createColumnFamily("CF2", columnFamilyOptions)) {
              try (RocksdbWriteoptions writeoptions = new RocksdbWriteoptions()) {
                var putter = db.put();
                putter.put(writeoptions, cf2, segmentOf(arena, "key3"), segmentOf(arena, "value3"));
                putter.put(writeoptions, cf2, segmentOf(arena, "key5"), segmentOf(arena, "value5"));
              }

              List<String> keys = List.of("key1", "key2", "key3", "key4", "key5");
              try (RocksdbReadoptions readoptions = new RocksdbReadoptions()) {
                var result = db.multiGet().get(readoptions, cf2, keys, false);
                assertThat(result.getCount()).isEqualTo(5);
                for (int i = 0; i < keys.size(); i++) {
                  assertThat(result.isError(i)).isFalse();
                }
                assertThat(result.getValue(0)).isEqualTo(MemorySegment.NULL);
                assertThat(result.getValue(1)).isEqualTo(MemorySegment.NULL);
                assertThat(stringOf(result.getValue(2))).isEqualTo("value3");
                assertThat(result.getValue(3)).isEqualTo(MemorySegment.NULL);
                assertThat(stringOf(result.getValue(4))).isEqualTo("value5");
              }

              ColumnFamilyHandle defaultColumnFamilyHandle =
                  db.columnFamily().defaultFamilyHandle();

              try (RocksdbReadoptions readoptions = new RocksdbReadoptions()) {
                var result = db.multiGet().get(readoptions, defaultColumnFamilyHandle, keys, false);
                assertThat(result.getCount()).isEqualTo(5);
                for (int i = 0; i < keys.size(); i++) {
                  assertThat(result.isError(i)).isFalse();
                }
                assertThat(result.getValue(0)).isEqualTo(MemorySegment.NULL);
                assertThat(stringOf(result.getValue(1))).isEqualTo("value2");
                assertThat(result.getValue(2)).isEqualTo(MemorySegment.NULL);
                assertThat(stringOf(result.getValue(3))).isEqualTo("value4");
                assertThat(result.getValue(4)).isEqualTo(MemorySegment.NULL);
              }

              // TODO (AP) errors returned from the multiGet()
            }
          }
        }
      }
    }
  }
}
