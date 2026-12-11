//  Copyright (c) 2016-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <set>
#include <thread>

#include "db/db_test_util.h"
#include "db/version_set.h"
#include "memory/arena.h"
#include "port/lang.h"
#include "port/stack_trace.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "table/merging_iterator.h"
#include "test_util/testutil.h"
#include "util/defer.h"
#include "util/random.h"
#include "utilities/merge_operators.h"

namespace ROCKSDB_NAMESPACE {

// TODO(cbi): parameterize the test to cover user-defined timestamp cases
class DBRangeDelTest : public DBTestBase {
 public:
  DBRangeDelTest() : DBTestBase("db_range_del_test", /*env_do_fsync=*/false) {}

  std::string GetNumericStr(int key) {
    uint64_t uint64_key = static_cast<uint64_t>(key);
    std::string str;
    str.resize(8);
    memcpy(str.data(), static_cast<void*>(&uint64_key), 8);
    return str;
  }

  // Exports the default column family, reopens a new empty DB through
  // `reopen`, and imports the export with `options` into a new column family
  // named "imported" with CreateColumnFamilyWithImport(). The new DB's last
  // sequence number starts below the sequence numbers of the exported files.
  // Sets `*cfh` to the handle of the new column family, which handles_ owns.
  // Callers wrap the call in ASSERT_NO_FATAL_FAILURE().
  void ExportAndImportDefault(const Options& options,
                              const std::function<void()>& reopen,
                              ColumnFamilyHandle** cfh) {
    *cfh = nullptr;
    const std::string export_dir = dbname_ + "_export";
    ASSERT_OK(DestroyDir(env_, export_dir));
    std::unique_ptr<ExportImportFilesMetaData> metadata;
    {
      Checkpoint* checkpoint = nullptr;
      ASSERT_OK(Checkpoint::Create(db_.get(), &checkpoint));
      std::unique_ptr<Checkpoint> checkpoint_guard(checkpoint);
      ExportImportFilesMetaData* raw_metadata = nullptr;
      ASSERT_OK(checkpoint->ExportColumnFamily(db_->DefaultColumnFamily(),
                                               export_dir, &raw_metadata));
      metadata.reset(raw_metadata);
    }
    reopen();
    if (HasFatalFailure()) {
      return;
    }
    ASSERT_OK(db_->CreateColumnFamilyWithImport(
        options, "imported", ImportColumnFamilyOptions(), *metadata, cfh));
    handles_.push_back(*cfh);
    ASSERT_OK(DestroyDir(env_, export_dir));
  }

  // Asserts that the smallest key of the last L1 file of `cfh` is
  // (`user_key`, `seq`, kTypeRangeDeletion).
  void AssertLastL1FileStartsAtRangeTombstone(ColumnFamilyHandle* cfh,
                                              const std::string& user_key,
                                              SequenceNumber seq) {
    std::vector<std::vector<FileMetaData>> files;
    dbfull()->TEST_GetFilesMetaData(cfh, &files);
    ASSERT_FALSE(files[1].empty());
    ParsedInternalKey smallest;
    ASSERT_OK(ParseInternalKey(files[1].back().smallest.Encode(), &smallest,
                               /*log_err_key=*/false));
    ASSERT_EQ(user_key, smallest.user_key.ToString());
    ASSERT_EQ(seq, smallest.sequence);
    ASSERT_EQ(kTypeRangeDeletion, smallest.type);
  }
};

// Tests for a TimedPut entry and a range tombstone in adjacent files of one
// atomic compaction unit (a run of files of one level that a compaction reads
// together, see Compaction::PopulateWithAtomicBoundaries()).
//
// Background: a compaction may swap a TimedPut entry (kTypeValuePreferredSeqno)
// to its preferred seqno, which is smaller than its own seqno. The swap must
// not let an older range tombstone cover the value. The compaction reads each
// non-L0 level through a LevelIterator, which adds the range tombstones of a
// file only when it opens that file.
//
// BuildLsm() builds this LSM for the first four tests (the seqnos are an
// example):
//   L6: [Key(1)] and [Key(6) .. Key(9)]. No L6 file holds Key(5), so a
//       compaction may swap the TimedPut of Key(5). Key(6) keeps the range
//       tombstone alive in the L5 -> L5 compaction below, which is not
//       bottommost.
//   L5, from one L0 file: an optional DeleteRange [Key(5), Key(7)) at seqno
//       104, then the value of Key(5) at seqno 105 (a TimedPut with a very old
//       write time, so its preferred seqno is below 104, or a Put), then
//       Key(8).
// A snapshot taken before the value of Key(5) keeps the L0 -> L5 compaction
// from swapping it. With `split`, that compaction cuts its output at the start
// of the range tombstone, so file A holds only Key(5)@105 and file B starts
// with the tombstone at Key(5). Then those tests compact all L5 files into L5
// with no snapshot. The other tests build their own LSM with cuts between two
// versions of one user key.
//
// The test parameter turns on blob files. A TimedPut value stays in the SST
// file until a compaction swaps it, and the swap happens before the value can
// move to a blob file, so the tests expect the same results with blob files.
class DBRangeDelTimedPutTest : public DBRangeDelTest,
                               public testing::WithParamInterface<bool> {
 protected:
  struct LsmShape {
    bool timed_put;
    bool range_tombstone;
    bool split;
  };

  // Opens an empty DB with 7 levels and no automatic compactions.
  void Reopen() {
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.num_levels = 7;
    // Gives TimedPut entries a preferred seqno from the seqno-to-time mapping.
    options.preserve_internal_time_seconds = 36000;
    // A min_blob_size of 0 moves every Put value to a blob file at flush, and
    // every swapped TimedPut value at compaction.
    options.enable_blob_files = GetParam();
    options.min_blob_size = 0;
    DestroyAndReopen(options);
  }

  // Returns the type of a Put value, or of a swapped TimedPut value, in an SST
  // file: kTypeBlobIndex when blob files are on, otherwise kTypeValue.
  ValueType PutType() const { return GetParam() ? kTypeBlobIndex : kTypeValue; }

  // Compacts all L0 files into L5. The compaction starts a new output file
  // before each entry for which `cut_before` returns true.
  void CompactL0ToL5(
      const std::function<bool(const ParsedInternalKey&)>& cut_before) {
    SyncPoint::GetInstance()->SetCallBack(
        "CompactionOutputs::ShouldStopBefore::manual_decision", [&](void* arg) {
          auto* decision = static_cast<std::pair<bool*, const Slice>*>(arg);
          ParsedInternalKey ikey;
          ASSERT_OK(ParseInternalKey(decision->second, &ikey,
                                     /*log_err_key=*/true));
          if (cut_before(ikey)) {
            *decision->first = true;
          }
        });
    SyncPoint::GetInstance()->EnableProcessing();
    EXPECT_OK(db_->CompactFiles(CompactionOptions(), LevelFileNames(0),
                                /*output_level=*/5));
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // Builds the LSM described above and returns the L5 file names.
  std::vector<std::string> BuildLsm(const LsmShape& shape) {
    Reopen();
    EXPECT_OK(Put(Key(1), "l6"));
    EXPECT_OK(Flush());
    MoveFilesToLevel(6);
    EXPECT_OK(Put(Key(6), "l6"));
    EXPECT_OK(Put(Key(9), "l6"));
    EXPECT_OK(Flush());
    MoveFilesToLevel(6);
    EXPECT_EQ("0,0,0,0,0,0,2", FilesPerLevel());

    if (shape.range_tombstone) {
      EXPECT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 Key(5), Key(7)));
    }
    const Snapshot* snapshot = db_->GetSnapshot();
    if (shape.timed_put) {
      EXPECT_OK(TimedPut(Key(5), "v", /*write_unix_time=*/1, WriteOptions()));
    } else {
      EXPECT_OK(Put(Key(5), "v"));
    }
    EXPECT_OK(Put(Key(8), "l5"));
    EXPECT_OK(Flush());

    CompactL0ToL5([&](const ParsedInternalKey& ikey) {
      return ikey.user_key == Key(8) ||
             (shape.split && ikey.user_key == Key(5) &&
              ikey.type == kTypeRangeDeletion);
    });
    db_->ReleaseSnapshot(snapshot);
    return LevelFileNames(5);
  }

  // Builds an L5 unit of two files and one more L5 file, over L6 = [Key(6)]:
  //   file A: Key(3) (a TimedPut with a very old write time), Key(4) new
  //   file B: Key(4) old, Key(7), and the range tombstone [Key(2), Key(8))
  //   file C: Key(9) (a TimedPut with a very old write time)
  // The L0 -> L5 compaction cuts between the two versions of Key(4), which a
  // snapshot keeps, so A and B form one unit. It drops the tombstone from A,
  // because no L6 data is under the range of A, and keeps it in B, because L6
  // has Key(6). C is a unit of its own. Snapshots keep that compaction from
  // swapping the TimedPuts. Without `point_split`, A and B are one file.
  void BuildTwoFileUnit(bool point_split) {
    Reopen();
    ASSERT_OK(Put(Key(6), "l6"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(6);
    ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel());

    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(2), Key(8)));
    const Snapshot* s1 = db_->GetSnapshot();
    ASSERT_OK(TimedPut(Key(3), "v", /*write_unix_time=*/1, WriteOptions()));
    ASSERT_OK(Put(Key(4), "old"));
    const Snapshot* s2 = db_->GetSnapshot();
    ASSERT_OK(Put(Key(4), "new"));
    ASSERT_OK(Put(Key(7), "l5"));
    ASSERT_OK(TimedPut(Key(9), "w", /*write_unix_time=*/1, WriteOptions()));
    ASSERT_OK(Flush());

    int key4_seen = 0;
    CompactL0ToL5([&](const ParsedInternalKey& ikey) {
      if (ikey.user_key == Key(9)) {
        return true;
      }
      // Cut before the second (older) version of Key(4).
      return ikey.user_key == Key(4) && ikey.type == PutType() &&
             ++key4_seen == 2 && point_split;
    });
    db_->ReleaseSnapshot(s2);
    db_->ReleaseSnapshot(s1);
    ASSERT_EQ(point_split ? "0,0,0,0,0,3,1" : "0,0,0,0,0,2,1", FilesPerLevel());
    ASSERT_EQ("v", Get(Key(3)));
    ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(3)));
    ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(9)));
  }

  std::vector<std::string> LevelFileNames(int level) {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    std::vector<std::string> names;
    for (const LiveFileMetaData& file : files) {
      if (file.level == level) {
        names.push_back(file.name);
      }
    }
    return names;
  }

  // Returns the type of the newest internal entry of `key`.
  ValueType NewestType(const std::string& key) {
    std::vector<KeyVersion> versions;
    EXPECT_OK(GetAllKeyVersions(db_.get(), key, key, /*max_num_ikeys=*/10,
                                &versions));
    EXPECT_FALSE(versions.empty());
    return versions.empty() ? kTypeDeletion
                            : static_cast<ValueType>(versions.front().type);
  }
};

// The TimedPut sits alone at the end of file A, and the range tombstone starts
// at the same user key in file B. The swap must not happen.
TEST_P(DBRangeDelTimedPutTest, NoSwapWhenTombstoneStartsInNextInputFile) {
  const std::vector<std::string> l5 =
      BuildLsm({/*timed_put=*/true, /*range_tombstone=*/true, /*split=*/true});
  // File A (only Key(5)), file B (from the tombstone start), and Key(8).
  ASSERT_EQ("0,0,0,0,0,3,2", FilesPerLevel());
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(5)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), l5, /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(5)));
}

// Control: the same entries in one file. The tombstone is in range_del_agg_
// when the swap is checked, so the existing check keeps the entry as is.
TEST_P(DBRangeDelTimedPutTest, NoSwapWhenTombstoneInSameInputFile) {
  const std::vector<std::string> l5 =
      BuildLsm({/*timed_put=*/true, /*range_tombstone=*/true, /*split=*/false});
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(5)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), l5, /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(5)));
}

// Control: the same split with a Put. A Put keeps its seqno, which is newer
// than the tombstone.
TEST_P(DBRangeDelTimedPutTest, PutKeptWhenTombstoneStartsInNextInputFile) {
  const std::vector<std::string> l5 =
      BuildLsm({/*timed_put=*/false, /*range_tombstone=*/true, /*split=*/true});
  ASSERT_EQ("0,0,0,0,0,3,2", FilesPerLevel());
  ASSERT_EQ("v", Get(Key(5)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), l5, /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(PutType(), NewestType(Key(5)));
}

// Control: without a tombstone and without a split, the L5 -> L5 compaction
// swaps the TimedPut to its preferred seqno.
TEST_P(DBRangeDelTimedPutTest, SwapWithoutTombstone) {
  const std::vector<std::string> l5 = BuildLsm(
      {/*timed_put=*/true, /*range_tombstone=*/false, /*split=*/false});
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(5)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), l5, /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(5)));
  ASSERT_EQ(PutType(), NewestType(Key(5)));
}

// The TimedPut of Key(3) is not at the split key. In the L5 -> L5 compaction
// of BuildTwoFileUnit(), the tombstone of file B is truncated to the unit
// start, which is in file A, so it would cover Key(3) after a swap. The
// TimedPut of Key(9) in file C is outside the unit and is still swapped. The
// loop also runs the same entries without the cut, as a control.
TEST_P(DBRangeDelTimedPutTest, NoSwapForKeyBeforeSplitKeyInSameUnit) {
  for (bool point_split : {true, false}) {
    SCOPED_TRACE(point_split ? "point_split" : "no_split");
    ASSERT_NO_FATAL_FAILURE(BuildTwoFileUnit(point_split));

    ASSERT_OK(db_->CompactFiles(CompactionOptions(), LevelFileNames(5),
                                /*output_level=*/5));
    ASSERT_EQ("v", Get(Key(3)));
    ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(3)));
    ASSERT_EQ("w", Get(Key(9)));
    ASSERT_EQ(PutType(), NewestType(Key(9)));
  }
}

// The same unit, compacted with L6 into L6. A bottommost compaction swaps the
// TimedPut of Key(3): the tombstone is older than the TimedPut and no snapshot
// needs it, so the bottommost output drops it and it cannot cover the swapped
// value.
TEST_P(DBRangeDelTimedPutTest, SwapForKeyInUnitInBottommostCompaction) {
  ASSERT_NO_FATAL_FAILURE(BuildTwoFileUnit(/*point_split=*/true));

  std::vector<std::string> inputs = LevelFileNames(5);
  for (const std::string& name : LevelFileNames(6)) {
    inputs.push_back(name);
  }
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/6));
  ASSERT_EQ("v", Get(Key(3)));
  ASSERT_EQ(PutType(), NewestType(Key(3)));
  ASSERT_EQ("w", Get(Key(9)));
}

// The TimedPut comes from another input level. The L5 inputs are one atomic
// compaction unit, file A = [Key(2), Key(4) new] and file B = [Key(4) old,
// ..., Key(7)], made the same way as in BuildTwoFileUnit(). A dropped the
// range tombstone [Key(1), Key(8)), and B kept it. The TimedPut of Key(3) is
// in L4. An L4 + L5 -> L5 compaction must not swap it, because B's tombstone,
// truncated to the unit start, would cover it.
TEST_P(DBRangeDelTimedPutTest, NoSwapForKeyFromOtherLevelInUnitRange) {
  Reopen();
  ASSERT_OK(Put(Key(6), "l6"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key(8)));
  const Snapshot* s1 = db_->GetSnapshot();
  ASSERT_OK(Put(Key(2), "a"));
  ASSERT_OK(Put(Key(4), "old"));
  const Snapshot* s2 = db_->GetSnapshot();
  ASSERT_OK(Put(Key(4), "new"));
  ASSERT_OK(Put(Key(7), "l5"));
  ASSERT_OK(Flush());
  int key4_seen = 0;
  CompactL0ToL5([&](const ParsedInternalKey& ikey) {
    // Cut before the second (older) version of Key(4).
    return ikey.user_key == Key(4) && ikey.type == PutType() &&
           ++key4_seen == 2;
  });
  db_->ReleaseSnapshot(s2);
  db_->ReleaseSnapshot(s1);
  ASSERT_EQ("0,0,0,0,0,2,1", FilesPerLevel());

  ASSERT_OK(TimedPut(Key(3), "v", /*write_unix_time=*/1, WriteOptions()));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), LevelFileNames(0),
                              /*output_level=*/4));
  ASSERT_EQ("0,0,0,0,1,2,1", FilesPerLevel());
  ASSERT_EQ("v", Get(Key(3)));

  std::vector<std::string> inputs = LevelFileNames(4);
  for (const std::string& name : LevelFileNames(5)) {
    inputs.push_back(name);
  }
  ASSERT_OK(db_->CompactFiles(CompactionOptions(), inputs, /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(3)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(3)));
}

// A unit of three files: the L0 -> L5 compaction cuts between the two versions
// of Key(4) and between the two versions of Key(5), which a snapshot keeps.
// File 1 holds the TimedPut of Key(3), and only file 3 keeps the range
// tombstone [Key(2), Key(8)) (L6 has Key(6) under its range). The tombstone of
// file 3, truncated to the unit start, would cover Key(3) after a swap.
TEST_P(DBRangeDelTimedPutTest, NoSwapForKeyInFirstFileOfThreeFileUnit) {
  Reopen();
  ASSERT_OK(Put(Key(6), "l6"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(8)));
  const Snapshot* s1 = db_->GetSnapshot();
  ASSERT_OK(TimedPut(Key(3), "v", /*write_unix_time=*/1, WriteOptions()));
  ASSERT_OK(Put(Key(4), "old"));
  ASSERT_OK(Put(Key(5), "old"));
  const Snapshot* s2 = db_->GetSnapshot();
  ASSERT_OK(Put(Key(4), "new"));
  ASSERT_OK(Put(Key(5), "new"));
  ASSERT_OK(Put(Key(7), "l5"));
  ASSERT_OK(Flush());

  int key4_seen = 0;
  int key5_seen = 0;
  CompactL0ToL5([&](const ParsedInternalKey& ikey) {
    // Cut before the second (older) version of Key(4) and of Key(5).
    if (ikey.type != PutType()) {
      return false;
    }
    return (ikey.user_key == Key(4) && ++key4_seen == 2) ||
           (ikey.user_key == Key(5) && ++key5_seen == 2);
  });
  db_->ReleaseSnapshot(s2);
  db_->ReleaseSnapshot(s1);
  ASSERT_EQ("0,0,0,0,0,3,1", FilesPerLevel());
  ASSERT_EQ("v", Get(Key(3)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), LevelFileNames(5),
                              /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(3)));
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(3)));
}

// Two files that are separate units, although the first file ends at the user
// key where the second one starts. The range tombstone [Key(2), Key(8)) spans
// the cut before Key(5), so file A ends with a tombstone sentinel at Key(5),
// which keeps A and B in separate units. The TimedPut of Key(1) in A is
// outside the tombstone, and the L5 -> L5 compaction still swaps it.
TEST_P(DBRangeDelTimedPutTest, SwapForKeyBeforeTombstoneSentinelCut) {
  Reopen();
  ASSERT_OK(Put(Key(3), "l6"));
  ASSERT_OK(Put(Key(6), "l6"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(TimedPut(Key(1), "v", /*write_unix_time=*/1, WriteOptions()));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(8)));
  ASSERT_OK(Put(Key(5), "l5"));
  ASSERT_OK(Put(Key(9), "l5"));
  ASSERT_OK(Flush());
  CompactL0ToL5([&](const ParsedInternalKey& ikey) {
    return ikey.user_key == Key(5) && ikey.type == PutType();
  });
  db_->ReleaseSnapshot(snapshot);
  ASSERT_EQ("0,0,0,0,0,2,1", FilesPerLevel());
  ASSERT_EQ(kTypeValuePreferredSeqno, NewestType(Key(1)));

  ASSERT_OK(db_->CompactFiles(CompactionOptions(), LevelFileNames(5),
                              /*output_level=*/5));
  ASSERT_EQ("v", Get(Key(1)));
  ASSERT_EQ(PutType(), NewestType(Key(1)));
  ASSERT_EQ("NOT_FOUND", Get(Key(3)));
  ASSERT_EQ("l5", Get(Key(5)));
}

INSTANTIATE_TEST_CASE_P(DBRangeDelTimedPutTest, DBRangeDelTimedPutTest,
                        testing::Bool());

TEST_F(DBRangeDelTest, NonBlockBasedTableNotSupported) {
  // TODO: figure out why MmapReads trips the iterator pinning assertion in
  // RangeDelAggregator. Ideally it would be supported; otherwise it should at
  // least be explicitly unsupported.
  for (auto config : {kPlainTableAllBytesPrefix, /* kWalDirAndMmapReads */}) {
    option_config_ = config;
    DestroyAndReopen(CurrentOptions());
    ASSERT_TRUE(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "dr1", "dr1")
                    .IsNotSupported());
  }
}

TEST_F(DBRangeDelTest, WriteBatchWithIndexNotSupported) {
  WriteBatchWithIndex indexedBatch{};
  ASSERT_TRUE(indexedBatch.DeleteRange(db_->DefaultColumnFamily(), "dr1", "dr1")
                  .IsNotSupported());
  ASSERT_TRUE(indexedBatch.DeleteRange("dr1", "dr1").IsNotSupported());
}

TEST_F(DBRangeDelTest, EndSameAsStartCoversNothing) {
  ASSERT_OK(db_->Put(WriteOptions(), "b", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", "b"));
  ASSERT_EQ("val", Get("b"));
}

TEST_F(DBRangeDelTest, EndComesBeforeStartInvalidArgument) {
  ASSERT_OK(db_->Put(WriteOptions(), "b", "val"));
  ASSERT_TRUE(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", "a")
          .IsInvalidArgument());
  ASSERT_EQ("val", Get("b"));
}

TEST_F(DBRangeDelTest, FlushOutputHasOnlyRangeTombstones) {
  do {
    DestroyAndReopen(CurrentOptions());
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               "dr1", "dr2"));
    ASSERT_OK(db_->Flush(FlushOptions()));
    ASSERT_EQ(1, NumTableFilesAtLevel(0));
  } while (ChangeOptions(kRangeDelSkipConfigs));
}

TEST_F(DBRangeDelTest, DictionaryCompressionWithOnlyRangeTombstones) {
  Options opts = CurrentOptions();
  opts.compression_opts.max_dict_bytes = 16384;
  Reopen(opts);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "dr1",
                             "dr2"));
  ASSERT_OK(db_->Flush(FlushOptions()));
}

TEST_F(DBRangeDelTest, CompactionOutputHasOnlyRangeTombstone) {
  do {
    Options opts = CurrentOptions();
    opts.disable_auto_compactions = true;
    opts.statistics = CreateDBStatistics();
    DestroyAndReopen(opts);

    // snapshot protects range tombstone from dropping due to becoming obsolete.
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
    ASSERT_OK(db_->Flush(FlushOptions()));

    ASSERT_EQ(1, NumTableFilesAtLevel(0));
    ASSERT_EQ(0, NumTableFilesAtLevel(1));
    ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                          true /* disallow_trivial_move */));
    ASSERT_EQ(0, NumTableFilesAtLevel(0));
    ASSERT_EQ(1, NumTableFilesAtLevel(1));
    ASSERT_EQ(0, TestGetTickerCount(opts, COMPACTION_RANGE_DEL_DROP_OBSOLETE));
    db_->ReleaseSnapshot(snapshot);
    // Skip cuckoo memtables, which do not support snapshots. Skip non-leveled
    // compactions as the above assertions about the number of files in a level
    // do not hold true.
  } while (ChangeOptions(kRangeDelSkipConfigs | kSkipUniversalCompaction |
                         kSkipFIFOCompaction));
}

TEST_F(DBRangeDelTest, CompactionOutputFilesExactlyFilled) {
  // regression test for exactly filled compaction output files. Previously
  // another file would be generated containing all range deletions, which
  // could invalidate the non-overlapping file boundary invariant.
  const int kNumPerFile = 4;
  const int kNumFiles = 2;
  const int kFileBytes = 9 << 10;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = kNumFiles;
  options.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  options.num_levels = 2;
  options.target_file_size_base = kFileBytes;
  BlockBasedTableOptions table_options;
  table_options.block_size_deviation = 50;  // each block holds two keys
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  Reopen(options);

  // snapshot protects range tombstone from dropping due to becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(1)));

  Random rnd(301);
  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    // Write 12K (4 values, each 3K)
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(3 << 10));
      ASSERT_OK(Put(Key(i * kNumPerFile + j), values[j]));
      if (j == 0 && i > 0) {
        ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
      }
    }
  }
  // put extra key to trigger final flush
  ASSERT_OK(Put("", ""));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(kNumFiles, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, MaxCompactionBytesCutsOutputFiles) {
  // Ensures range deletion spanning multiple compaction output files that are
  // cut by max_compaction_bytes will have non-overlapping key-ranges.
  // https://github.com/meta/rocksdb/issues/1778
  const int kNumFiles = 2;
  const int kNumPerFile = 1 << 8;
  const int kBytesPerVal = 1 << 12;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  opts.disable_auto_compactions = true;
  opts.level0_file_num_compaction_trigger = kNumFiles;
  opts.max_compaction_bytes = kNumPerFile * kBytesPerVal;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  // Want max_compaction_bytes to trigger the end of compaction output file, not
  // target_file_size_base, so make the latter much bigger
  //  opts.target_file_size_base = 100 * opts.max_compaction_bytes;
  opts.target_file_size_base = 1;
  DestroyAndReopen(opts);

  // snapshot protects range tombstone from dropping due to becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();

  Random rnd(301);

  ASSERT_OK(Put(GetNumericStr(0), rnd.RandomString(kBytesPerVal)));
  ASSERT_OK(
      Put(GetNumericStr(kNumPerFile - 1), rnd.RandomString(kBytesPerVal)));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(GetNumericStr(kNumPerFile), rnd.RandomString(kBytesPerVal)));
  ASSERT_OK(
      Put(GetNumericStr(kNumPerFile * 2 - 1), rnd.RandomString(kBytesPerVal)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(NumTableFilesAtLevel(2), 2);

  ASSERT_OK(
      db_->SetOptions(db_->DefaultColumnFamily(),
                      {{"target_file_size_base",
                        std::to_string(100 * opts.max_compaction_bytes)}}));

  // It spans the whole key-range, thus will be included in all output files
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             GetNumericStr(0),
                             GetNumericStr(kNumFiles * kNumPerFile - 1)));

  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    // Write 1MB (256 values, each 4K)
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(kBytesPerVal));
      ASSERT_OK(Put(GetNumericStr(kNumPerFile * i + j), values[j]));
    }
    // extra entry to trigger SpecialSkipListFactory's flush
    ASSERT_OK(Put(GetNumericStr(kNumPerFile), ""));
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_EQ(i + 1, NumTableFilesAtLevel(0));
  }

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr,
                                        /*column_family=*/nullptr,
                                        /*disallow_trivial_move=*/true));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_GE(NumTableFilesAtLevel(1), 2);
  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);

  for (size_t i = 0; i + 1 < files[1].size(); ++i) {
    ASSERT_TRUE(InternalKeyComparator(opts.comparator)
                    .Compare(files[1][i].largest, files[1][i + 1].smallest) <
                0);
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, SentinelsOmittedFromOutputFile) {
  // Regression test for bug where sentinel range deletions (i.e., ones with
  // sequence number of zero) were included in output files.
  // snapshot protects range tombstone from dropping due to becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();

  // gaps between ranges creates sentinels in our internal representation
  std::vector<std::pair<std::string, std::string>> range_dels = {
      {"a", "b"}, {"c", "d"}, {"e", "f"}};
  for (const auto& range_del : range_dels) {
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               range_del.first, range_del.second));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  ASSERT_GT(files[0][0].fd.smallest_seqno, 0);

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, FlushRangeDelsSameStartKey) {
  ASSERT_OK(db_->Put(WriteOptions(), "b1", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "c"));
  ASSERT_OK(db_->Put(WriteOptions(), "b2", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "b"));
  // first iteration verifies query correctness in memtable, second verifies
  // query correctness for a single SST file
  for (int i = 0; i < 2; ++i) {
    if (i > 0) {
      ASSERT_OK(db_->Flush(FlushOptions()));
      ASSERT_EQ(1, NumTableFilesAtLevel(0));
    }
    std::string value;
    ASSERT_TRUE(db_->Get(ReadOptions(), "b1", &value).IsNotFound());
    ASSERT_OK(db_->Get(ReadOptions(), "b2", &value));
  }
}

TEST_F(DBRangeDelTest, CompactRangeDelsSameStartKey) {
  ASSERT_OK(db_->Put(WriteOptions(), "unused",
                     "val"));  // prevents empty after compaction
  ASSERT_OK(db_->Put(WriteOptions(), "b1", "val"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "c"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "b"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(3, NumTableFilesAtLevel(0));

  for (int i = 0; i < 2; ++i) {
    if (i > 0) {
      ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                            true /* disallow_trivial_move */));
      ASSERT_EQ(0, NumTableFilesAtLevel(0));
      ASSERT_EQ(1, NumTableFilesAtLevel(1));
    }
    std::string value;
    ASSERT_TRUE(db_->Get(ReadOptions(), "b1", &value).IsNotFound());
  }
}

TEST_F(DBRangeDelTest, FlushRemovesCoveredKeys) {
  const int kNum = 300;
  const int kRangeBegin = 50;
  const int kRangeEnd = 250;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  DestroyAndReopen(opts);

  // Write a third before snapshot, a third between snapshot and tombstone, and
  // a third after the tombstone. Keys older than snapshot or newer than the
  // tombstone should be preserved.
  const Snapshot* snapshot = nullptr;
  for (int i = 0; i < kNum; ++i) {
    if (i == kNum / 3) {
      snapshot = db_->GetSnapshot();
    } else if (i == 2 * kNum / 3) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 GetNumericStr(kRangeBegin),
                                 GetNumericStr(kRangeEnd)));
    }
    ASSERT_OK(db_->Put(WriteOptions(), GetNumericStr(i), "val"));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));

  for (int i = 0; i < kNum; ++i) {
    ReadOptions read_opts;
    read_opts.ignore_range_deletions = true;
    std::string value;
    if (i < kRangeBegin || i > kRangeEnd || i < kNum / 3 || i >= 2 * kNum / 3) {
      ASSERT_OK(db_->Get(read_opts, GetNumericStr(i), &value));
    } else {
      ASSERT_TRUE(db_->Get(read_opts, GetNumericStr(i), &value).IsNotFound());
    }
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, CompactionRemovesCoveredKeys) {
  const int kNumPerFile = 100;
  const int kNumFiles = 4;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  opts.disable_auto_compactions = true;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  opts.num_levels = 2;
  opts.statistics = CreateDBStatistics();
  DestroyAndReopen(opts);

  for (int i = 0; i < kNumFiles; ++i) {
    if (i > 0) {
      // range tombstone covers first half of the previous file
      ASSERT_OK(db_->DeleteRange(
          WriteOptions(), db_->DefaultColumnFamily(),
          GetNumericStr((i - 1) * kNumPerFile),
          GetNumericStr((i - 1) * kNumPerFile + kNumPerFile / 2)));
    }
    // Make sure a given key appears in each file so compaction won't be able to
    // use trivial move, which would happen if the ranges were non-overlapping.
    // Also, we need an extra element since flush is only triggered when the
    // number of keys is one greater than SpecialSkipListFactory's limit.
    // We choose a key outside the key-range used by the test to avoid conflict.
    ASSERT_OK(db_->Put(WriteOptions(), GetNumericStr(kNumPerFile * kNumFiles),
                       "val"));

    for (int j = 0; j < kNumPerFile; ++j) {
      ASSERT_OK(
          db_->Put(WriteOptions(), GetNumericStr(i * kNumPerFile + j), "val"));
    }
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_EQ(i + 1, NumTableFilesAtLevel(0));
  }
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_GT(NumTableFilesAtLevel(1), 0);
  ASSERT_EQ((kNumFiles - 1) * kNumPerFile / 2,
            TestGetTickerCount(opts, COMPACTION_KEY_DROP_RANGE_DEL));

  for (int i = 0; i < kNumFiles; ++i) {
    for (int j = 0; j < kNumPerFile; ++j) {
      ReadOptions read_opts;
      read_opts.ignore_range_deletions = true;
      std::string value;
      if (i == kNumFiles - 1 || j >= kNumPerFile / 2) {
        ASSERT_OK(
            db_->Get(read_opts, GetNumericStr(i * kNumPerFile + j), &value));
      } else {
        ASSERT_TRUE(
            db_->Get(read_opts, GetNumericStr(i * kNumPerFile + j), &value)
                .IsNotFound());
      }
    }
  }
}

TEST_F(DBRangeDelTest, ValidLevelSubcompactionBoundaries) {
  const int kNumPerFile = 100;
  const int kNumFiles = 4;
  const int kFileBytes = 100 << 10;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = kNumFiles;
  options.max_bytes_for_level_base = 2 * kFileBytes;
  options.max_subcompactions = 4;
  options.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  options.num_levels = 3;
  options.target_file_size_base = kFileBytes;
  options.target_file_size_multiplier = 1;
  options.max_compaction_bytes = 1500;
  Reopen(options);

  Random rnd(301);
  for (int i = 0; i < 2; ++i) {
    for (int j = 0; j < kNumFiles; ++j) {
      if (i > 0) {
        // delete [95,105) in two files, [295,305) in next two
        int mid = (j + (1 - j % 2)) * kNumPerFile;
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   Key(mid - 5), Key(mid + 5)));
      }
      std::vector<std::string> values;
      // Write 100KB (100 values, each 1K)
      for (int k = 0; k < kNumPerFile; k++) {
        values.push_back(rnd.RandomString(990));
        ASSERT_OK(Put(Key(j * kNumPerFile + k), values[k]));
      }
      // put extra key to trigger flush
      ASSERT_OK(Put("", ""));
      ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
      if (j < kNumFiles - 1) {
        // background compaction may happen early for kNumFiles'th file
        ASSERT_EQ(NumTableFilesAtLevel(0), j + 1);
      }
      if (j == options.level0_file_num_compaction_trigger - 1) {
        // When i == 1, compaction will output some files to L1, at which point
        // L1 is not bottommost so range deletions cannot be compacted away. The
        // new L1 files must be generated with non-overlapping key ranges even
        // though multiple subcompactions see the same ranges deleted, else an
        // assertion will fail.
        //
        // Only enable auto-compactions when we're ready; otherwise, the
        // oversized L0 (relative to base_level) causes the compaction to run
        // earlier.
        ASSERT_OK(db_->EnableAutoCompaction({db_->DefaultColumnFamily()}));
        ASSERT_OK(dbfull()->TEST_WaitForCompact());
        ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                                  {{"disable_auto_compactions", "true"}}));
        ASSERT_EQ(NumTableFilesAtLevel(0), 0);
        ASSERT_GT(NumTableFilesAtLevel(1), 0);
        ASSERT_GT(NumTableFilesAtLevel(2), 0);
      }
    }
  }
}

TEST_F(DBRangeDelTest, ValidUniversalSubcompactionBoundaries) {
  const int kNumPerFile = 100;
  const int kFilesPerLevel = 4;
  const int kNumLevels = 4;
  Options options = CurrentOptions();
  options.compaction_options_universal.min_merge_width = kFilesPerLevel;
  options.compaction_options_universal.max_merge_width = kFilesPerLevel;
  options.compaction_options_universal.size_ratio = 10;
  options.compaction_style = kCompactionStyleUniversal;
  options.level0_file_num_compaction_trigger = kFilesPerLevel;
  options.max_subcompactions = 4;
  options.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  options.num_levels = kNumLevels;
  options.target_file_size_base = kNumPerFile << 10;
  options.target_file_size_multiplier = 1;
  Reopen(options);

  Random rnd(301);
  for (int i = 0; i < kNumLevels - 1; ++i) {
    for (int j = 0; j < kFilesPerLevel; ++j) {
      if (i == kNumLevels - 2) {
        // insert range deletions [95,105) in two files, [295,305) in next two
        // to prepare L1 for later manual compaction.
        int mid = (j + (1 - j % 2)) * kNumPerFile;
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   Key(mid - 5), Key(mid + 5)));
      }
      std::vector<std::string> values;
      // Write 100KB (100 values, each 1K)
      for (int k = 0; k < kNumPerFile; k++) {
        // For the highest level, use smaller value size such that it does not
        // prematurely cause auto compaction due to range tombstone adding
        // additional compensated file size
        values.push_back(rnd.RandomString((i == kNumLevels - 2) ? 600 : 990));
        ASSERT_OK(Put(Key(j * kNumPerFile + k), values[k]));
      }
      // put extra key to trigger flush
      ASSERT_OK(Put("", ""));
      ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
      if (j < kFilesPerLevel - 1) {
        // background compaction may happen early for kFilesPerLevel'th file
        ASSERT_EQ(NumTableFilesAtLevel(0), j + 1);
      }
    }
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_EQ(NumTableFilesAtLevel(0), 0);
    if (i == kNumLevels - 2) {
      // For the highest level, value size is smaller (see Put() above),
      // so output file number is smaller.
      ASSERT_GT(NumTableFilesAtLevel(kNumLevels - 1 - i), kFilesPerLevel - 2);
    } else {
      ASSERT_GT(NumTableFilesAtLevel(kNumLevels - 1 - i), kFilesPerLevel - 1);
    }
  }
  // Now L1-L3 are full, when we compact L1->L2 we should see (1) subcompactions
  // happen since input level > 0; (2) range deletions are not dropped since
  // output level is not bottommost. If no file boundary assertion fails, that
  // probably means universal compaction + subcompaction + range deletion are
  // compatible.
  ASSERT_OK(dbfull()->RunManualCompaction(
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd(),
      1 /* input_level */, 2 /* output_level */, CompactRangeOptions(),
      nullptr /* begin */, nullptr /* end */, true /* exclusive */,
      true /* disallow_trivial_move */,
      std::numeric_limits<uint64_t>::max() /* max_file_num_to_ignore */,
      "" /*trim_ts*/));
}

TEST_F(DBRangeDelTest, CompactionRemovesCoveredMergeOperands) {
  const int kNumPerFile = 3;
  const int kNumFiles = 3;
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(2 * kNumPerFile));
  opts.merge_operator = MergeOperators::CreateUInt64AddOperator();
  opts.num_levels = 2;
  Reopen(opts);

  // Iterates kNumFiles * kNumPerFile + 1 times since flushing the last file
  // requires an extra entry.
  for (int i = 0; i <= kNumFiles * kNumPerFile; ++i) {
    if (i % kNumPerFile == 0 && i / kNumPerFile == kNumFiles - 1) {
      // Delete merge operands from all but the last file
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "key", "key_"));
    }
    std::string val;
    PutFixed64(&val, i);
    ASSERT_OK(db_->Merge(WriteOptions(), "key", val));
    // we need to prevent trivial move using Puts so compaction will actually
    // process the merge operands.
    ASSERT_OK(db_->Put(WriteOptions(), "prevent_trivial_move", ""));
    if (i > 0 && i % kNumPerFile == 0) {
      ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    }
  }

  ReadOptions read_opts;
  read_opts.ignore_range_deletions = true;
  std::string expected;
  std::string actual;
  ASSERT_OK(db_->Get(read_opts, "key", &actual));
  PutFixed64(&expected, 45);  // 1+2+...+9
  ASSERT_EQ(expected, actual);

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));

  expected.clear();
  ASSERT_OK(db_->Get(read_opts, "key", &actual));
  uint64_t tmp;
  Slice tmp2(actual);
  GetFixed64(&tmp2, &tmp);
  PutFixed64(&expected, 30);  // 6+7+8+9 (earlier operands covered by tombstone)
  ASSERT_EQ(expected, actual);
}

TEST_F(DBRangeDelTest, PutDeleteRangeMergeFlush) {
  // Test the sequence of operations: (1) Put, (2) DeleteRange, (3) Merge, (4)
  // Flush. The `CompactionIterator` previously had a bug where we forgot to
  // check for covering range tombstones when processing the (1) Put, causing
  // it to reappear after the flush.
  Options opts = CurrentOptions();
  opts.merge_operator = MergeOperators::CreateUInt64AddOperator();
  Reopen(opts);

  std::string val;
  PutFixed64(&val, 1);
  ASSERT_OK(db_->Put(WriteOptions(), "key", val));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "key",
                             "key_"));
  ASSERT_OK(db_->Merge(WriteOptions(), "key", val));
  ASSERT_OK(db_->Flush(FlushOptions()));

  ReadOptions read_opts;
  std::string expected;
  std::string actual;
  ASSERT_OK(db_->Get(read_opts, "key", &actual));
  PutFixed64(&expected, 1);
  ASSERT_EQ(expected, actual);
}

TEST_F(DBRangeDelTest, ObsoleteTombstoneCleanup) {
  // During compaction to bottommost level, verify range tombstones older than
  // the oldest snapshot are removed, while others are preserved.
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.num_levels = 2;
  opts.statistics = CreateDBStatistics();
  Reopen(opts);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "dr1",
                             "dr10"));  // obsolete after compaction
  ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "dr2",
                             "dr20"));  // protected by snapshot
  ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
  ASSERT_OK(db_->Flush(FlushOptions()));

  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr, nullptr));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, TestGetTickerCount(opts, COMPACTION_RANGE_DEL_DROP_OBSOLETE));

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, TableEvictedDuringScan) {
  // The RangeDelAggregator holds pointers into range deletion blocks created by
  // table readers. This test ensures the aggregator can still access those
  // blocks even if it outlives the table readers that created them.
  //
  // DBIter always keeps readers open for L0 files. So, in order to test
  // aggregator outliving reader, we need to have deletions in L1 files, which
  // are opened/closed on-demand during the scan. This is accomplished by
  // setting kNumRanges > level0_stop_writes_trigger, which prevents deletions
  // from all lingering in L0 (there is at most one range deletion per L0 file).
  //
  // The first L1 file will contain a range deletion since its begin key is 0.
  // SeekToFirst() references that table's reader and adds its range tombstone
  // to the aggregator. Upon advancing beyond that table's key-range via Next(),
  // the table reader will be unreferenced by the iterator. Since we manually
  // call Evict() on all readers before the full scan, this unreference causes
  // the reader's refcount to drop to zero and thus be destroyed.
  //
  // When it is destroyed, we do not remove its range deletions from the
  // aggregator. So, subsequent calls to Next() must be able to use these
  // deletions to decide whether a key is covered. This will work as long as
  // the aggregator properly references the range deletion block.
  const int kNum = 25;
  const int kRangeBegin = 0;
  const int kRangeEnd = 7;
  const int kNumRanges = 5;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  opts.level0_file_num_compaction_trigger = 4;
  opts.level0_stop_writes_trigger = 4;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(1));
  opts.num_levels = 2;
  BlockBasedTableOptions bbto;
  bbto.cache_index_and_filter_blocks = true;
  bbto.block_cache = NewLRUCache(8 << 20);
  opts.table_factory.reset(NewBlockBasedTableFactory(bbto));
  DestroyAndReopen(opts);

  // Hold a snapshot so range deletions can't become obsolete during compaction
  // to bottommost level (i.e., L1).
  const Snapshot* snapshot = db_->GetSnapshot();
  for (int i = 0; i < kNum; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), GetNumericStr(i), "val"));
    if (i > 0) {
      ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    }
    if (i >= kNum / 2 && i < kNum / 2 + kNumRanges) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 GetNumericStr(kRangeBegin),
                                 GetNumericStr(kRangeEnd)));
    }
  }
  // Must be > 1 so the first L1 file can be closed before scan finishes
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_GT(NumTableFilesAtLevel(1), 1);
  std::vector<uint64_t> file_numbers = ListTableFiles(env_, dbname_);

  ReadOptions read_opts;
  auto* iter = db_->NewIterator(read_opts);
  ASSERT_OK(iter->status());
  int expected = kRangeEnd;
  iter->SeekToFirst();
  for (auto file_number : file_numbers) {
    // This puts table caches in the state of being externally referenced only
    // so they are destroyed immediately upon iterator unreferencing.
    TableCache::Evict(dbfull()->TEST_table_cache(), file_number);
  }
  for (; iter->Valid(); iter->Next()) {
    ASSERT_EQ(GetNumericStr(expected), iter->key());
    ++expected;
    // Keep clearing block cache's LRU so range deletion block can be freed as
    // soon as its refcount drops to zero.
    bbto.block_cache->EraseUnRefEntries();
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(kNum, expected);
  delete iter;
  db_->ReleaseSnapshot(snapshot);

  // Also test proper cache handling in GetRangeTombstoneIterator,
  // via TablesRangeTombstoneSummary. (This once triggered memory leak
  // report with ASAN.)
  opts.max_open_files = 1;
  Reopen(opts);

  std::string str;
  ASSERT_OK(dbfull()->TablesRangeTombstoneSummary(db_->DefaultColumnFamily(),
                                                  100, &str));
}

TEST_F(DBRangeDelTest, GetCoveredKeyFromMutableMemtable) {
  do {
    DestroyAndReopen(CurrentOptions());
    ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));

    ReadOptions read_opts;
    std::string value;
    ASSERT_TRUE(db_->Get(read_opts, "key", &value).IsNotFound());
  } while (ChangeOptions(kRangeDelSkipConfigs));
}

TEST_F(DBRangeDelTest, GetCoveredKeyFromImmutableMemtable) {
  do {
    Options opts = CurrentOptions();
    opts.max_write_buffer_number = 3;
    opts.min_write_buffer_number_to_merge = 2;
    // SpecialSkipListFactory lets us specify maximum number of elements the
    // memtable can hold. It switches the active memtable to immutable (flush is
    // prevented by the above options) upon inserting an element that would
    // overflow the memtable.
    opts.memtable_factory.reset(test::NewSpecialSkipListFactory(1));
    DestroyAndReopen(opts);

    ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
    ASSERT_OK(db_->Put(WriteOptions(), "blah", "val"));

    ReadOptions read_opts;
    std::string value;
    ASSERT_TRUE(db_->Get(read_opts, "key", &value).IsNotFound());
  } while (ChangeOptions(kRangeDelSkipConfigs));
}

TEST_F(DBRangeDelTest, GetCoveredKeyFromSst) {
  do {
    DestroyAndReopen(CurrentOptions());
    ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
    // snapshot prevents key from being deleted during flush
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
    ASSERT_OK(db_->Flush(FlushOptions()));

    ReadOptions read_opts;
    std::string value;
    ASSERT_TRUE(db_->Get(read_opts, "key", &value).IsNotFound());
    db_->ReleaseSnapshot(snapshot);
  } while (ChangeOptions(kRangeDelSkipConfigs));
}

TEST_F(DBRangeDelTest, GetCoveredMergeOperandFromMemtable) {
  const int kNumMergeOps = 10;
  Options opts = CurrentOptions();
  opts.merge_operator = MergeOperators::CreateUInt64AddOperator();
  Reopen(opts);

  for (int i = 0; i < kNumMergeOps; ++i) {
    std::string val;
    PutFixed64(&val, i);
    ASSERT_OK(db_->Merge(WriteOptions(), "key", val));
    if (i == kNumMergeOps / 2) {
      // deletes [0, 5]
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "key", "key_"));
    }
  }

  ReadOptions read_opts;
  std::string expected;
  std::string actual;
  ASSERT_OK(db_->Get(read_opts, "key", &actual));
  PutFixed64(&expected, 30);  // 6+7+8+9
  ASSERT_EQ(expected, actual);

  expected.clear();
  read_opts.ignore_range_deletions = true;
  ASSERT_OK(db_->Get(read_opts, "key", &actual));
  PutFixed64(&expected, 45);  // 0+1+2+...+9
  ASSERT_EQ(expected, actual);
}

TEST_F(DBRangeDelTest, GetIgnoresRangeDeletions) {
  Options opts = CurrentOptions();
  opts.max_write_buffer_number = 4;
  opts.min_write_buffer_number_to_merge = 3;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(1));
  Reopen(opts);

  ASSERT_OK(db_->Put(WriteOptions(), "sst_key", "val"));
  // snapshot prevents key from being deleted during flush
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Put(WriteOptions(), "imm_key", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db_->Put(WriteOptions(), "mem_key", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));

  ReadOptions read_opts;
  read_opts.ignore_range_deletions = true;
  for (std::string key : {"sst_key", "imm_key", "mem_key"}) {
    std::string value;
    ASSERT_OK(db_->Get(read_opts, key, &value));
  }
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, IteratorRemovesCoveredKeys) {
  const int kNum = 200;
  const int kRangeBegin = 50;
  const int kRangeEnd = 150;
  const int kNumPerFile = 25;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  DestroyAndReopen(opts);

  // Write half of the keys before the tombstone and half after the tombstone.
  // Only covered keys (i.e., within the range and older than the tombstone)
  // should be deleted.
  for (int i = 0; i < kNum; ++i) {
    if (i == kNum / 2) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 GetNumericStr(kRangeBegin),
                                 GetNumericStr(kRangeEnd)));
    }
    ASSERT_OK(db_->Put(WriteOptions(), GetNumericStr(i), "val"));
  }
  ReadOptions read_opts;
  auto* iter = db_->NewIterator(read_opts);
  ASSERT_OK(iter->status());

  int expected = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_EQ(GetNumericStr(expected), iter->key());
    if (expected == kRangeBegin - 1) {
      expected = kNum / 2;
    } else {
      ++expected;
    }
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(kNum, expected);
  delete iter;
}

TEST_F(DBRangeDelTest, IteratorOverUserSnapshot) {
  const int kNum = 200;
  const int kRangeBegin = 50;
  const int kRangeEnd = 150;
  const int kNumPerFile = 25;
  Options opts = CurrentOptions();
  opts.comparator = test::Uint64Comparator();
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(kNumPerFile));
  DestroyAndReopen(opts);

  const Snapshot* snapshot = nullptr;
  // Put a snapshot before the range tombstone, verify an iterator using that
  // snapshot sees all inserted keys.
  for (int i = 0; i < kNum; ++i) {
    if (i == kNum / 2) {
      snapshot = db_->GetSnapshot();
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 GetNumericStr(kRangeBegin),
                                 GetNumericStr(kRangeEnd)));
    }
    ASSERT_OK(db_->Put(WriteOptions(), GetNumericStr(i), "val"));
  }
  ReadOptions read_opts;
  read_opts.snapshot = snapshot;
  auto* iter = db_->NewIterator(read_opts);
  ASSERT_OK(iter->status());

  int expected = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ASSERT_EQ(GetNumericStr(expected), iter->key());
    ++expected;
  }
  ASSERT_EQ(kNum / 2, expected);
  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, IteratorIgnoresRangeDeletions) {
  Options opts = CurrentOptions();
  opts.max_write_buffer_number = 4;
  opts.min_write_buffer_number_to_merge = 3;
  opts.memtable_factory.reset(test::NewSpecialSkipListFactory(1));
  Reopen(opts);

  ASSERT_OK(db_->Put(WriteOptions(), "sst_key", "val"));
  // snapshot prevents key from being deleted during flush
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->Put(WriteOptions(), "imm_key", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(db_->Put(WriteOptions(), "mem_key", "val"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));

  ReadOptions read_opts;
  read_opts.ignore_range_deletions = true;
  auto* iter = db_->NewIterator(read_opts);
  ASSERT_OK(iter->status());
  int i = 0;
  std::string expected[] = {"imm_key", "mem_key", "sst_key"};
  for (iter->SeekToFirst(); iter->Valid(); iter->Next(), ++i) {
    std::string key;
    ASSERT_EQ(expected[i], iter->key());
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(3, i);
  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

#ifndef ROCKSDB_UBSAN_RUN
TEST_F(DBRangeDelTest, TailingIteratorRangeTombstoneUnsupported) {
  ASSERT_OK(db_->Put(WriteOptions(), "key", "val"));
  // snapshot prevents key from being deleted during flush
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));

  // iterations check unsupported in memtable, l0, and then l1
  for (int i = 0; i < 3; ++i) {
    ReadOptions read_opts;
    read_opts.tailing = true;
    auto* iter = db_->NewIterator(read_opts);
    if (i == 2) {
      // For L1+, iterators over files are created on-demand, so need seek
      iter->SeekToFirst();
    }
    ASSERT_TRUE(iter->status().IsNotSupported());

    delete iter;
    if (i == 0) {
      ASSERT_OK(db_->Flush(FlushOptions()));
    } else if (i == 1) {
      MoveFilesToLevel(1);
    }
  }
  db_->ReleaseSnapshot(snapshot);
}
#endif  // !ROCKSDB_UBSAN_RUN

TEST_F(DBRangeDelTest, SubcompactionHasEmptyDedicatedRangeDelFile) {
  const int kNumFiles = 2;
  const int kNumKeysPerFile = 4;
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.level0_file_num_compaction_trigger = kNumFiles;
  options.max_subcompactions = 2;
  options.num_levels = 2;
  options.target_file_size_base = 4096;
  Reopen(options);

  // need a L1 file for subcompaction to be triggered
  ASSERT_OK(
      db_->Put(WriteOptions(), db_->DefaultColumnFamily(), Key(0), "val"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);

  // put enough keys to fill up the first subcompaction, and later range-delete
  // them so that the first subcompaction outputs no key-values. In that case
  // it'll consider making an SST file dedicated to range deletions.
  for (int i = 0; i < kNumKeysPerFile; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), db_->DefaultColumnFamily(), Key(i),
                       std::string(1024, 'a')));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(kNumKeysPerFile)));

  // the above range tombstone can be dropped, so that one alone won't cause a
  // dedicated file to be opened. We can make one protected by snapshot that
  // must be considered. Make its range outside the first subcompaction's range
  // to exercise the tricky part of the code.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(kNumKeysPerFile + 1),
                             Key(kNumKeysPerFile + 2)));
  ASSERT_OK(db_->Flush(FlushOptions()));

  ASSERT_EQ(kNumFiles, NumTableFilesAtLevel(0));
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  ASSERT_OK(db_->EnableAutoCompaction({db_->DefaultColumnFamily()}));
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, MemtableBloomFilter) {
  // regression test for #2743. the range delete tombstones in memtable should
  // be added even when Get() skips searching due to its prefix bloom filter
  const int kMemtableSize = 1 << 20;              // 1MB
  const int kMemtablePrefixFilterSize = 1 << 13;  // 8KB
  const int kNumKeys = 1000;
  const int kPrefixLen = 8;
  Options options = CurrentOptions();
  options.memtable_prefix_bloom_size_ratio =
      static_cast<double>(kMemtablePrefixFilterSize) / kMemtableSize;
  options.prefix_extractor.reset(
      ROCKSDB_NAMESPACE::NewFixedPrefixTransform(kPrefixLen));
  options.write_buffer_size = kMemtableSize;
  Reopen(options);

  for (int i = 0; i < kNumKeys; ++i) {
    ASSERT_OK(Put(Key(i), "val"));
  }
  ASSERT_OK(Flush());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(kNumKeys)));
  for (int i = 0; i < kNumKeys; ++i) {
    std::string value;
    ASSERT_TRUE(db_->Get(ReadOptions(), Key(i), &value).IsNotFound());
  }
}

TEST_F(DBRangeDelTest, CompactionTreatsSplitInputLevelDeletionAtomically) {
  // This test originally verified that compaction treated files containing a
  // split range deletion in the input level as an atomic unit. I.e.,
  // compacting any input-level file(s) containing a portion of the range
  // deletion causes all other input-level files containing portions of that
  // same range deletion to be included in the compaction. Range deletion
  // tombstones are now truncated to sstable boundaries which removed the need
  // for that behavior (which could lead to excessively large
  // compactions).
  const int kNumFilesPerLevel = 4;
  const int kValueBytes = 4 << 10;
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.level0_file_num_compaction_trigger = kNumFilesPerLevel;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(2 /* num_entries_flush */));
  // max file size could be 2x of target file size, so set it to half of that
  options.target_file_size_base = kValueBytes / 2;
  options.max_compaction_bytes = 1500;
  // i == 0: CompactFiles
  // i == 1: CompactRange
  // i == 2: automatic compaction
  for (int i = 0; i < 3; ++i) {
    DestroyAndReopen(options);

    ASSERT_OK(Put(Key(0), ""));
    ASSERT_OK(db_->Flush(FlushOptions()));
    MoveFilesToLevel(2);
    ASSERT_EQ(1, NumTableFilesAtLevel(2));

    // snapshot protects range tombstone from dropping due to becoming obsolete.
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(0), Key(2 * kNumFilesPerLevel)));

    Random rnd(301);
    std::string value = rnd.RandomString(kValueBytes);
    for (int j = 0; j < kNumFilesPerLevel; ++j) {
      // give files overlapping key-ranges to prevent trivial move
      ASSERT_OK(Put(Key(j), value));
      ASSERT_OK(Put(Key(2 * kNumFilesPerLevel - 1 - j), value));
      if (j > 0) {
        ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
        ASSERT_EQ(j, NumTableFilesAtLevel(0));
      }
    }
    // put extra key to trigger final flush
    ASSERT_OK(Put("", ""));
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_OK(dbfull()->TEST_WaitForCompact());
    ASSERT_EQ(0, NumTableFilesAtLevel(0));
    ASSERT_EQ(kNumFilesPerLevel, NumTableFilesAtLevel(1));

    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    if (i == 0) {
      ASSERT_OK(db_->CompactFiles(
          CompactionOptions(), {meta.levels[1].files[0].name}, 2 /* level */));
      ASSERT_EQ(0, NumTableFilesAtLevel(1));
    } else if (i == 1) {
      auto begin_str = Key(0);
      auto end_str = Key(1);
      Slice begin = begin_str;
      Slice end = end_str;
      ASSERT_OK(db_->CompactRange(CompactRangeOptions(), &begin, &end));
      ASSERT_EQ(3, NumTableFilesAtLevel(1));
    } else if (i == 2) {
      ASSERT_OK(db_->SetOptions(db_->DefaultColumnFamily(),
                                {{"max_bytes_for_level_base", "10000"}}));
      ASSERT_OK(dbfull()->TEST_WaitForCompact());
      ASSERT_EQ(1, NumTableFilesAtLevel(1));
    }
    ASSERT_GT(NumTableFilesAtLevel(2), 0);

    db_->ReleaseSnapshot(snapshot);
  }
}

TEST_F(DBRangeDelTest, RangeTombstoneEndKeyAsSstableUpperBound) {
  // Test the handling of the range-tombstone end-key as the
  // upper-bound for an sstable.

  const int kNumFilesPerLevel = 2;
  const int kValueBytes = 4 << 10;
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.level0_file_num_compaction_trigger = kNumFilesPerLevel;
  options.memtable_factory.reset(
      test::NewSpecialSkipListFactory(2 /* num_entries_flush */));
  // Compaction can generate files of size at most 2 * target_file_size_base.
  options.target_file_size_base = kValueBytes / 2;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);

  // Create an initial sstable at L2:
  //   [key000000#1,1, key000000#1,1]
  ASSERT_OK(Put(Key(0), ""));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // A snapshot protects the range tombstone from dropping due to
  // becoming obsolete.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(2 * kNumFilesPerLevel)));

  // Create 2 additional sstables in L0. Note that the first sstable
  // contains the range tombstone.
  //   [key000000#3,1, key000004#72057594037927935,15]
  //   [key000001#5,1, key000002#6,1]
  Random rnd(301);
  std::string value = rnd.RandomString(kValueBytes);
  for (int j = 0; j < kNumFilesPerLevel; ++j) {
    // Give files overlapping key-ranges to prevent a trivial move when we
    // compact from L0 to L1.
    ASSERT_OK(Put(Key(j), value));
    ASSERT_OK(Put(Key(2 * kNumFilesPerLevel - 1 - j), value));
    ASSERT_OK(db_->Flush(FlushOptions()));
    ASSERT_EQ(j + 1, NumTableFilesAtLevel(0));
  }
  // Compact the 2 L0 sstables to L1, resulting in the following LSM. There
  // are 2 sstables generated in L1 due to the target_file_size_base setting.
  //   L1:
  //     [key000000#3,1, key000002#72057594037927935,15]
  //     [key000002#6,1, key000004#72057594037927935,15]
  //   L2:
  //     [key000000#1,1, key000000#1,1]
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  ASSERT_EQ(
      files[1][0].largest.Encode(),
      InternalKey(Key(2), kMaxSequenceNumber, kTypeRangeDeletion).Encode());
  ASSERT_EQ(files[1][1].smallest.Encode(),
            InternalKey(Key(2), 6, kTypeValue).Encode());

  {
    // Compact the second sstable in L1:
    //   L1:
    //     [key000000#3,1, key000002#72057594037927935,15]
    //   L2:
    //     [key000000#1,1, key000000#1,1]
    //     [key000002#6,1, key000004#72057594037927935,15]
    //
    // At the same time, verify the compaction does not cause the key at the
    // endpoint (key000002#6,1) to disappear.
    ASSERT_EQ(value, Get(Key(2)));
    auto begin_str = Key(3);
    const ROCKSDB_NAMESPACE::Slice begin = begin_str;
    ASSERT_OK(dbfull()->TEST_CompactRange(1, &begin, nullptr));
    ASSERT_EQ(1, NumTableFilesAtLevel(1));
    ASSERT_EQ(2, NumTableFilesAtLevel(2));
    ASSERT_EQ(value, Get(Key(2)));
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
    ASSERT_EQ(files[2][1].smallest.Encode(),
              InternalKey(Key(2), 6, kTypeValue).Encode());
    ASSERT_EQ(
        files[2][1].largest.Encode(),
        InternalKey(Key(4), kMaxSequenceNumber, kTypeRangeDeletion).Encode());
  }

  {
    // Compact the first sstable in L1. This should be copacetic, but
    // was previously resulting in overlapping sstables in L2 due to
    // mishandling of the range tombstone end-key when used as the
    // largest key for an sstable. The resulting LSM structure should
    // be:
    //
    //   L2:
    //     [key000000#1,1, key000001#72057594037927935,15]
    //     [key000001#5,1, key000002#72057594037927935,15]
    //     [key000002#6,1, key000004#72057594037927935,15]
    auto begin_str = Key(0);
    const ROCKSDB_NAMESPACE::Slice begin = begin_str;
    ASSERT_OK(dbfull()->TEST_CompactRange(1, &begin, &begin));
    ASSERT_EQ(0, NumTableFilesAtLevel(1));
    ASSERT_EQ(3, NumTableFilesAtLevel(2));
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
    ASSERT_EQ(
        files[2][0].largest.Encode(),
        InternalKey(Key(1), kMaxSequenceNumber, kTypeRangeDeletion).Encode());
    ASSERT_EQ(files[2][1].smallest.Encode(),
              InternalKey(Key(1), 5, kTypeValue).Encode());
    ASSERT_EQ(
        files[2][1].largest.Encode(),
        InternalKey(Key(2), kMaxSequenceNumber, kTypeRangeDeletion).Encode());
    ASSERT_EQ(files[2][2].smallest.Encode(),
              InternalKey(Key(2), 6, kTypeValue).Encode());
    ASSERT_EQ(
        files[2][2].largest.Encode(),
        InternalKey(Key(4), kMaxSequenceNumber, kTypeRangeDeletion).Encode());
  }

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, UnorderedTombstones) {
  // Regression test for #2752. Range delete tombstones between
  // different snapshot stripes are not stored in order, so the first
  // tombstone of each snapshot stripe should be checked as a smallest
  // candidate.
  Options options = CurrentOptions();
  DestroyAndReopen(options);

  auto cf = db_->DefaultColumnFamily();

  ASSERT_OK(db_->Put(WriteOptions(), cf, "a", "a"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr));
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "b", "c"));
  // Hold a snapshot to separate these two delete ranges.
  auto snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), cf, "a", "b"));
  ASSERT_OK(db_->Flush(FlushOptions(), cf));
  db_->ReleaseSnapshot(snapshot);

  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(cf, &files);
  ASSERT_EQ(1, files[0].size());
  ASSERT_EQ("a", files[0][0].smallest.user_key());
  ASSERT_EQ("c", files[0][0].largest.user_key());

  std::string v;
  auto s = db_->Get(ReadOptions(), "a", &v);
  ASSERT_TRUE(s.IsNotFound());
}

class MockMergeOperator : public MergeOperator {
  // Mock non-associative operator. Non-associativity is expressed by lack of
  // implementation for any `PartialMerge*` functions.
 public:
  bool FullMergeV2(const MergeOperationInput& merge_in,
                   MergeOperationOutput* merge_out) const override {
    assert(merge_out != nullptr);
    merge_out->new_value = merge_in.operand_list.back().ToString();
    return true;
  }

  const char* Name() const override { return "MockMergeOperator"; }
};

TEST_F(DBRangeDelTest, KeyAtOverlappingEndpointReappears) {
  // This test uses a non-associative merge operator since that is a convenient
  // way to get compaction to write out files with overlapping user-keys at the
  // endpoints. Note, however, overlapping endpoints can also occur with other
  // value types (Put, etc.), assuming the right snapshots are present.
  const int kFileBytes = 1 << 20;
  const int kValueBytes = 1 << 10;
  const int kNumFiles = 4;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.merge_operator = std::make_shared<MockMergeOperator>();
  options.target_file_size_base = kFileBytes;
  Reopen(options);

  // Push dummy data to L3 so that our actual test files on L0-L2
  // will not be considered "bottommost" level, otherwise compaction
  // may prevent us from creating overlapping user keys
  // as on the bottommost layer MergeHelper
  ASSERT_OK(db_->Merge(WriteOptions(), "key", "dummy"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(3);

  Random rnd(301);
  const Snapshot* snapshot = nullptr;
  for (int i = 0; i < kNumFiles; ++i) {
    for (int j = 0; j < kFileBytes / kValueBytes; ++j) {
      auto value = rnd.RandomString(kValueBytes);
      ASSERT_OK(db_->Merge(WriteOptions(), "key", value));
    }
    if (i == kNumFiles - 1) {
      // Take snapshot to prevent covered merge operands from being dropped by
      // compaction.
      snapshot = db_->GetSnapshot();
      // The DeleteRange is the last write so all merge operands are covered.
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "key", "key_"));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  ASSERT_EQ(kNumFiles, NumTableFilesAtLevel(0));
  std::string value;
  ASSERT_TRUE(db_->Get(ReadOptions(), "key", &value).IsNotFound());

  ASSERT_OK(dbfull()->TEST_CompactRange(
      0 /* level */, nullptr /* begin */, nullptr /* end */,
      nullptr /* column_family */, true /* disallow_trivial_move */));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  // Now we have multiple files at L1 all containing a single user key, thus
  // guaranteeing overlap in the file endpoints.
  ASSERT_GT(NumTableFilesAtLevel(1), 1);

  // Verify no merge operands reappeared after the compaction.
  ASSERT_TRUE(db_->Get(ReadOptions(), "key", &value).IsNotFound());

  // Compact and verify again. It's worthwhile because now the files have
  // tighter endpoints, so we can verify that doesn't mess anything up.
  ASSERT_OK(dbfull()->TEST_CompactRange(
      1 /* level */, nullptr /* begin */, nullptr /* end */,
      nullptr /* column_family */, true /* disallow_trivial_move */));
  ASSERT_GT(NumTableFilesAtLevel(2), 1);
  ASSERT_TRUE(db_->Get(ReadOptions(), "key", &value).IsNotFound());

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, UntruncatedTombstoneDoesNotDeleteNewerKey) {
  // Verify a key newer than a range tombstone cannot be deleted by being
  // compacted to the bottom level (and thus having its seqnum zeroed) before
  // the range tombstone. This used to happen when range tombstones were
  // untruncated on reads such that they extended past their file boundaries.
  //
  // Test summary:
  //
  // - L1 is bottommost.
  // - A couple snapshots are strategically taken to prevent seqnums from being
  //   zeroed, range tombstone from being dropped, merge operands from being
  //   dropped, and merge operands from being combined.
  // - Left half of files in L1 all have same user key, ensuring their file
  //   boundaries overlap. In the past this would cause range tombstones to be
  //   untruncated.
  // - Right half of L1 files all have different keys, ensuring no overlap.
  // - A range tombstone spans all L1 keys, so it is stored in every L1 file.
  // - Keys in the right side of the key-range are overwritten. These are
  //   compacted down to L1 after releasing snapshots such that their seqnums
  //   will be zeroed.
  // - A full range scan is performed. If the tombstone in the left L1 files
  //   were untruncated, it would now cover keys newer than it (but with zeroed
  //   seqnums) in the right L1 files.
  const int kFileBytes = 1 << 20;
  const int kValueBytes = 1 << 10;
  const int kNumFiles = 4;
  const int kMaxKey = kNumFiles * kFileBytes / kValueBytes;
  const int kKeysOverwritten = 10;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.merge_operator = std::make_shared<MockMergeOperator>();
  options.num_levels = 2;
  options.target_file_size_base = kFileBytes;
  Reopen(options);

  Random rnd(301);
  // - snapshots[0] prevents merge operands from being combined during
  //   compaction.
  // - snapshots[1] prevents merge operands from being dropped due to the
  //   covering range tombstone.
  const Snapshot* snapshots[] = {nullptr, nullptr};
  for (int i = 0; i < kNumFiles; ++i) {
    for (int j = 0; j < kFileBytes / kValueBytes; ++j) {
      auto value = rnd.RandomString(kValueBytes);
      std::string key;
      if (i < kNumFiles / 2) {
        key = Key(0);
      } else {
        key = Key(1 + i * kFileBytes / kValueBytes + j);
      }
      ASSERT_OK(db_->Merge(WriteOptions(), key, value));
    }
    if (i == 0) {
      snapshots[0] = db_->GetSnapshot();
    }
    if (i == kNumFiles - 1) {
      snapshots[1] = db_->GetSnapshot();
      // The DeleteRange is the last write so all merge operands are covered.
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 Key(0), Key(kMaxKey + 1)));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  ASSERT_EQ(kNumFiles, NumTableFilesAtLevel(0));

  auto get_key_count = [this]() -> int {
    auto* iter = db_->NewIterator(ReadOptions());
    assert(iter->status().ok());
    iter->SeekToFirst();
    int keys_found = 0;
    for (; iter->Valid(); iter->Next()) {
      ++keys_found;
    }
    EXPECT_OK(iter->status());
    delete iter;
    return keys_found;
  };

  // All keys should be covered
  ASSERT_EQ(0, get_key_count());

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr /* begin_key */,
                              nullptr /* end_key */));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  // Roughly the left half of L1 files should have overlapping boundary keys,
  // while the right half should not.
  ASSERT_GE(NumTableFilesAtLevel(1), kNumFiles);

  // Now overwrite a few keys that are in L1 files that definitely don't have
  // overlapping boundary keys.
  for (int i = kMaxKey; i > kMaxKey - kKeysOverwritten; --i) {
    auto value = rnd.RandomString(kValueBytes);
    ASSERT_OK(db_->Merge(WriteOptions(), Key(i), value));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));

  // The overwritten keys are in L0 now, so clearly aren't covered by the range
  // tombstone in L1.
  ASSERT_EQ(kKeysOverwritten, get_key_count());

  // Release snapshots so seqnums can be zeroed when L0->L1 happens.
  db_->ReleaseSnapshot(snapshots[0]);
  db_->ReleaseSnapshot(snapshots[1]);

  auto begin_key_storage = Key(kMaxKey - kKeysOverwritten + 1);
  auto end_key_storage = Key(kMaxKey);
  Slice begin_key(begin_key_storage);
  Slice end_key(end_key_storage);
  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), &begin_key, &end_key));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_GE(NumTableFilesAtLevel(1), kNumFiles);

  ASSERT_EQ(kKeysOverwritten, get_key_count());
}

TEST_F(DBRangeDelTest, DeletedMergeOperandReappearsIterPrev) {
  // Exposes a bug where we were using
  // `RangeDelPositioningMode::kBackwardTraversal` while scanning merge operands
  // in the forward direction. Confusingly, this case happened during
  // `DBIter::Prev`. It could cause assertion failure, or reappearing keys.
  const int kFileBytes = 1 << 20;
  const int kValueBytes = 1 << 10;
  // Need multiple keys so we can get results when calling `Prev()` after
  // `SeekToLast()`.
  const int kNumKeys = 3;
  const int kNumFiles = 4;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.merge_operator = std::make_shared<MockMergeOperator>();
  options.target_file_size_base = kFileBytes;
  Reopen(options);

  Random rnd(301);
  const Snapshot* snapshot = nullptr;
  for (int i = 0; i < kNumFiles; ++i) {
    for (int j = 0; j < kFileBytes / kValueBytes; ++j) {
      auto value = rnd.RandomString(kValueBytes);
      ASSERT_OK(db_->Merge(WriteOptions(), Key(j % kNumKeys), value));
      if (i == 0 && j == kNumKeys) {
        // Take snapshot to prevent covered merge operands from being dropped or
        // merged by compaction.
        snapshot = db_->GetSnapshot();
        // Do a DeleteRange near the beginning so only the oldest merge operand
        // for each key is covered. This ensures the sequence of events:
        //
        // - `DBIter::Prev()` is called
        // - After several same versions of the same user key are encountered,
        //   it decides to seek using `DBIter::FindValueForCurrentKeyUsingSeek`.
        // - Binary searches to the newest version of the key, which is in the
        //   leftmost file containing the user key.
        // - Scans forwards to collect all merge operands. Eventually reaches
        //   the rightmost file containing the oldest merge operand, which
        //   should be covered by the `DeleteRange`. If `RangeDelAggregator`
        //   were not properly using `kForwardTraversal` here, that operand
        //   would reappear.
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   Key(0), Key(kNumKeys + 1)));
      }
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
  }
  ASSERT_EQ(kNumFiles, NumTableFilesAtLevel(0));

  ASSERT_OK(db_->CompactRange(CompactRangeOptions(), nullptr /* begin_key */,
                              nullptr /* end_key */));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_GT(NumTableFilesAtLevel(1), 1);

  auto* iter = db_->NewIterator(ReadOptions());
  ASSERT_OK(iter->status());
  iter->SeekToLast();
  int keys_found = 0;
  for (; iter->Valid(); iter->Prev()) {
    ++keys_found;
  }
  ASSERT_OK(iter->status());
  delete iter;
  ASSERT_EQ(kNumKeys, keys_found);

  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, SnapshotPreventsDroppedKeys) {
  const int kFileBytes = 1 << 20;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = kFileBytes;
  Reopen(options);

  ASSERT_OK(Put(Key(0), "a"));
  const Snapshot* snapshot = db_->GetSnapshot();

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(10)));

  ASSERT_OK(db_->Flush(FlushOptions()));

  ReadOptions read_opts;
  read_opts.snapshot = snapshot;
  auto* iter = db_->NewIterator(read_opts);
  ASSERT_OK(iter->status());

  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(Key(0), iter->key());

  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());

  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, SnapshotPreventsDroppedKeysInImmMemTables) {
  const int kFileBytes = 1 << 20;

  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = kFileBytes;
  Reopen(options);

  // block flush thread -> pin immtables in memory
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->LoadDependency({
      {"SnapshotPreventsDroppedKeysInImmMemTables:AfterNewIterator",
       "DBImpl::BGWorkFlush"},
  });
  SyncPoint::GetInstance()->EnableProcessing();

  ASSERT_OK(Put(Key(0), "a"));
  std::unique_ptr<const Snapshot, std::function<void(const Snapshot*)>>
      snapshot(db_->GetSnapshot(),
               [this](const Snapshot* s) { db_->ReleaseSnapshot(s); });

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(10)));

  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  ReadOptions read_opts;
  read_opts.snapshot = snapshot.get();
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
  ASSERT_OK(iter->status());

  TEST_SYNC_POINT("SnapshotPreventsDroppedKeysInImmMemTables:AfterNewIterator");

  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(Key(0), iter->key());

  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBRangeDelTest, RangeTombstoneWrittenToMinimalSsts) {
  // Adapted from
  // https://github.com/cockroachdb/cockroach/blob/de8b3ea603dd1592d9dc26443c2cc92c356fbc2f/pkg/storage/engine/rocksdb_test.go#L1267-L1398.
  // Regression test for issue where range tombstone was written to more files
  // than necessary when it began exactly at the begin key in the next
  // compaction output file.
  const int kFileBytes = 1 << 20;
  const int kValueBytes = 4 << 10;
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  // Have a bit of slack in the size limits but we enforce them more strictly
  // when manually flushing/compacting.
  options.max_compaction_bytes = 2 * kFileBytes;
  options.target_file_size_base = 2 * kFileBytes;
  options.write_buffer_size = 2 * kFileBytes;
  Reopen(options);

  Random rnd(301);
  for (char first_char : {'a', 'b', 'c'}) {
    for (int i = 0; i < kFileBytes / kValueBytes; ++i) {
      std::string key(1, first_char);
      key.append(Key(i));
      std::string value = rnd.RandomString(kValueBytes);
      ASSERT_OK(Put(key, value));
    }
    ASSERT_OK(db_->Flush(FlushOptions()));
    MoveFilesToLevel(2);
  }
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(3, NumTableFilesAtLevel(2));

  // Populate the memtable lightly while spanning the whole key-space. The
  // setting of `max_compaction_bytes` will cause the L0->L1 to output multiple
  // files to prevent a large L1->L2 compaction later.
  ASSERT_OK(Put("a", "val"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             "c" + Key(1), "d"));
  // Our compaction output file cutting logic currently only considers point
  // keys. So, in order for the range tombstone to have a chance at landing at
  // the start of a new file, we need a point key at the range tombstone's
  // start.
  // TODO(ajkr): remove this `Put` after file cutting accounts for range
  // tombstones (#3977).
  ASSERT_OK(Put("c" + Key(1), "value"));
  ASSERT_OK(db_->Flush(FlushOptions()));

  // Ensure manual L0->L1 compaction cuts the outputs before the range tombstone
  // and the range tombstone is only placed in the second SST.
  std::string begin_key_storage("c" + Key(1));
  Slice begin_key(begin_key_storage);
  std::string end_key_storage("d");
  Slice end_key(end_key_storage);
  ASSERT_OK(dbfull()->TEST_CompactRange(
      0 /* level */, &begin_key /* begin */, &end_key /* end */,
      nullptr /* column_family */, true /* disallow_trivial_move */));
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  std::vector<LiveFileMetaData> all_metadata;
  std::vector<LiveFileMetaData> l1_metadata;
  db_->GetLiveFilesMetaData(&all_metadata);
  for (const auto& metadata : all_metadata) {
    if (metadata.level == 1) {
      l1_metadata.push_back(metadata);
    }
  }
  std::sort(l1_metadata.begin(), l1_metadata.end(),
            [&](const LiveFileMetaData& a, const LiveFileMetaData& b) {
              return options.comparator->Compare(a.smallestkey, b.smallestkey) <
                     0;
            });
  ASSERT_EQ("a", l1_metadata[0].smallestkey);
  ASSERT_EQ("a", l1_metadata[0].largestkey);
  ASSERT_EQ("c" + Key(1), l1_metadata[1].smallestkey);
  ASSERT_EQ("d", l1_metadata[1].largestkey);

  TablePropertiesCollection all_table_props;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&all_table_props));
  int64_t num_range_deletions = 0;
  for (const auto& name_and_table_props : all_table_props) {
    const auto& name = name_and_table_props.first;
    const auto& table_props = name_and_table_props.second;
    // The range tombstone should only be output to the second L1 SST.
    if (name.size() >= l1_metadata[1].name.size() &&
        name.substr(name.size() - l1_metadata[1].name.size())
                .compare(l1_metadata[1].name) == 0) {
      ASSERT_EQ(1, table_props->num_range_deletions);
      ++num_range_deletions;
    } else {
      ASSERT_EQ(0, table_props->num_range_deletions);
    }
  }
  ASSERT_EQ(1, num_range_deletions);
}

TEST_F(DBRangeDelTest, LevelCompactOutputCutAtRangeTombstoneForTtlFiles) {
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.compaction_pri = kMinOverlappingRatio;
  options.disable_auto_compactions = true;
  options.ttl = 24 * 60 * 60;  // 24 hours
  options.target_file_size_base = 8 << 10;
  env_->SetMockSleep();
  options.env = env_;
  DestroyAndReopen(options);

  Random rnd(301);
  // Fill some data so that future compactions are not bottommost level
  // compaction, and hence they would try cut around files for ttl
  for (int i = 5; i < 10; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(3);
  ASSERT_EQ("0,0,0,1", FilesPerLevel());

  for (int i = 5; i < 10; ++i) {
    ASSERT_OK(Put(Key(i), rnd.RandomString(1 << 10)));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,1,0,1", FilesPerLevel());

  env_->MockSleepForSeconds(20 * 60 * 60);
  // Prevent range tombstone from being dropped during compaction.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(11), Key(12)));
  ASSERT_OK(Put(Key(0), rnd.RandomString(1 << 10)));
  ASSERT_OK(Flush());
  ASSERT_EQ("1,1,0,1", FilesPerLevel());
  // L0 file is new, L1 and L3 file are old and qualified for TTL
  env_->MockSleepForSeconds(10 * 60 * 60);
  MoveFilesToLevel(1);
  // L1 output should be cut into 3 files:
  // File 0: Key(0)
  // File 1: (qualified for TTL): Key(5) - Key(10)
  // File 1: DeleteRange [11, 12)
  ASSERT_EQ("0,3,0,1", FilesPerLevel());
  db_->ReleaseSnapshot(snapshot);
}

// Test SST partitioner cut after every single key
class SingleKeySstPartitioner : public SstPartitioner {
 public:
  const char* Name() const override { return "SingleKeySstPartitioner"; }

  PartitionerResult ShouldPartition(
      const PartitionerRequest& /*request*/) override {
    return kRequired;
  }

  bool CanDoTrivialMove(const Slice& /*smallest_user_key*/,
                        const Slice& /*largest_user_key*/) override {
    return false;
  }
};

class SingleKeySstPartitionerFactory : public SstPartitionerFactory {
 public:
  static const char* kClassName() { return "SingleKeySstPartitionerFactory"; }
  const char* Name() const override { return kClassName(); }

  std::unique_ptr<SstPartitioner> CreatePartitioner(
      const SstPartitioner::Context& /* context */) const override {
    return std::unique_ptr<SstPartitioner>(new SingleKeySstPartitioner());
  }
};

TEST_F(DBRangeDelTest, CompactionEmitRangeTombstoneToSSTPartitioner) {
  Options options = CurrentOptions();
  auto factory = std::make_shared<SingleKeySstPartitionerFactory>();
  options.sst_partitioner_factory = factory;
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  Random rnd(301);
  // range deletion keys are not processed when compacting to bottommost level,
  // so creating a file at older level to make the next compaction not
  // bottommost level
  ASSERT_OK(db_->Put(WriteOptions(), Key(4), rnd.RandomString(10)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);

  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(10)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(5)));
  ASSERT_OK(Flush());
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(1);
  // SSTPartitioner decides to cut when range tombstone start key is passed to
  // it. Note that the range tombstone [2, 5) itself span multiple keys, but we
  // are not able to partition within its range yet.
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
}

namespace {
// Records the compaction output files that were started, and how many of them
// were empty and not kept.
class CompactionOutputListener : public EventListener {
 public:
  void OnTableFileCreationStarted(
      const TableFileCreationBriefInfo& info) override {
    if (info.reason == TableFileCreationReason::kCompaction) {
      std::lock_guard<std::mutex> lock(mutex_);
      started_paths_.push_back(info.file_path);
    }
  }

  void OnTableFileCreated(const TableFileCreationInfo& info) override {
    if (info.reason == TableFileCreationReason::kCompaction &&
        info.status.IsAborted()) {
      std::lock_guard<std::mutex> lock(mutex_);
      ++num_not_kept_;
    }
  }

  std::vector<std::string> TakeStartedPaths() {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::exchange(started_paths_, {});
  }

  int TakeNumNotKept() {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::exchange(num_not_kept_, 0);
  }

 private:
  std::mutex mutex_;
  std::vector<std::string> started_paths_;
  int num_not_kept_ = 0;
};
}  // namespace

TEST_F(DBRangeDelTest, BottommostCompactionEmitRangeTombstoneToSSTPartitioner) {
  // A range tombstone after the last point key must reach the SSTPartitioner
  // at the bottommost level too. Otherwise the tombstone is appended to the
  // file holding the point key and extends that file across the partition
  // boundary, so no file starting at the boundary fits in the level.
  // The fixed-prefix factory exercises the partitioner's prefix fast path,
  // and SingleKeySstPartitionerFactory its per-key ShouldPartition() path.
  // Each Key(i) is 9 bytes, so a 9-byte prefix puts every key in its own
  // partition.
  for (const auto& factory :
       std::vector<std::shared_ptr<SstPartitionerFactory>>{
           NewSstPartitionerFixedPrefixFactory(9),
           std::make_shared<SingleKeySstPartitionerFactory>()}) {
    SCOPED_TRACE(factory->Name());
    Options options = CurrentOptions();
    options.sst_partitioner_factory = factory;
    options.disable_auto_compactions = true;
    options.level_compaction_dynamic_level_bytes = true;
    auto listener = std::make_shared<CompactionOutputListener>();
    options.listeners.push_back(listener);
    DestroyAndReopen(options);
    const int bottommost_level = options.num_levels - 1;

    ASSERT_OK(Put(Key(1), "val"));
    // Keeps the tombstone from being dropped at the bottommost level
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(2), Key(5)));
    ASSERT_OK(Flush());

    CompactRangeOptions cro;
    cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

    ColumnFamilyMetaData cf_meta;
    db_->GetColumnFamilyMetaData(&cf_meta);
    const std::vector<SstFileMetaData>& files =
        cf_meta.levels[bottommost_level].files;
    ASSERT_EQ(2, files.size());
    ASSERT_EQ(Key(1), files[0].largestkey);
    ASSERT_EQ(Key(2), files[1].smallestkey);
    ASSERT_EQ(0, listener->TakeNumNotKept());
    listener->TakeStartedPaths();

    // Once nothing pins it, the tombstone is dropped. The file cut for it is
    // still created, but it is empty, so the compaction deletes it before
    // installing its outputs: it is never part of the LSM.
    db_->ReleaseSnapshot(snapshot);
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
    ASSERT_EQ(1, NumTableFilesAtLevel(bottommost_level));
    ASSERT_EQ(1, listener->TakeNumNotKept());
    const std::vector<std::string> started = listener->TakeStartedPaths();
    ASSERT_EQ(2, started.size());
    int num_on_disk = 0;
    for (const auto& path : started) {
      const Status exists = env_->FileExists(path);
      if (exists.ok()) {
        ++num_on_disk;
      } else {
        ASSERT_TRUE(exists.IsNotFound()) << exists.ToString();
      }
    }
    ASSERT_EQ(1, num_on_disk);
  }
}

TEST_F(DBRangeDelTest, BottommostRangeTombstoneAtSameUserKeyAsPointKey) {
  // At the bottommost level a point key's seqno can be zeroed, so it sorts
  // after a range tombstone that starts at the same user key. The partitioner
  // must not cut between them, even one that requires a cut for every key.
  Options options = CurrentOptions();
  options.sst_partitioner_factory =
      std::make_shared<SingleKeySstPartitionerFactory>();
  options.disable_auto_compactions = true;
  options.level_compaction_dynamic_level_bytes = true;
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;

  // The tombstone is dropped.
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(1), "val"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(5)));
  ASSERT_OK(Put(Key(2), "val"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("val", Get(Key(2)));

  // A newer tombstone covering the same user key is kept by a snapshot, so it
  // is written to every output file that overlaps it.
  DestroyAndReopen(options);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(5)));
  ASSERT_OK(Put(Key(2), "val"));
  ASSERT_OK(Flush());
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key(4)));
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ("NOT_FOUND", Get(Key(2)));
  ASSERT_EQ("val", Get(Key(2), snapshot));
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, OversizeCompactionGapBetweenPointKeyAndTombstone) {
  // L2 has 2 files
  // L2_0: 0, 1, 2, 3, 4
  // L2_1: 5, 6, 7
  // L0 has 1 file
  // L0: 0, [5, 6), 8
  // max_compaction_bytes is less than the size of L2_0 and L2_1.
  // When compacting L0 into L1, it should split into 3 files:
  // compaction output should cut before key 5 and key 8 to
  // limit future compaction size.
  const int kNumPerFile = 4;
  const int kNumFiles = 2;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 9 * 1024;
  options.max_compaction_bytes = 9 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(3 << 10));
      ASSERT_OK(Put(Key(i * kNumPerFile + j), values[j]));
    }
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(2);
  ASSERT_EQ(2, NumTableFilesAtLevel(2));
  ASSERT_OK(Put(Key(0), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(5),
                             Key(6)));
  ASSERT_OK(Put(Key(8), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(3, NumTableFilesAtLevel(1));
}

TEST_F(DBRangeDelTest, OversizeCompactionGapBetweenTombstone) {
  // L2 has two files
  // L2_0: 0, 1, 2, 3, 4. L2_1: 5, 6, 7
  // L0 has two range tombstones [0, 1), [7, 8).
  // max_compaction_bytes is less than the size of L2_0.
  // When compacting L0 into L1, the two range tombstones should be
  // split into two files.
  const int kNumPerFile = 4;
  const int kNumFiles = 2;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 9 * 1024;
  options.max_compaction_bytes = 9 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    // Write 12K (4 values, each 3K)
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(3 << 10));
      ASSERT_OK(Put(Key(i * kNumPerFile + j), values[j]));
    }
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(2);
  ASSERT_EQ(2, NumTableFilesAtLevel(2));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(1)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(7),
                             Key(8)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  // This is L0 -> L1 compaction
  // The two range tombstones are broken up into two output files
  // to limit compaction size.
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
}

TEST_F(DBRangeDelTest, OversizeCompactionPointKeyWithinRangetombstone) {
  // L2 has two files
  // L2_0: 0, 1, 2, 3, 4. L2_1: 6, 7, 8
  // L0 has [0, 9) and point key 5
  // max_compaction_bytes is less than the size of L2_0.
  // When compacting L0 into L1, the compaction should cut at point key 5.
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 9 * 1024;
  options.max_compaction_bytes = 9 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < 9; ++i) {
    if (i == 5) {
      ++i;
    }
    ASSERT_OK(Put(Key(i), rnd.RandomString(3 << 10)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(2);
  ASSERT_EQ(2, NumTableFilesAtLevel(2));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(9)));
  ASSERT_OK(Put(Key(5), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
}

TEST_F(DBRangeDelTest, OverlappedTombstones) {
  const int kNumPerFile = 4;
  const int kNumFiles = 2;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 9 * 1024;
  options.max_compaction_bytes = 9 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    // Write 12K (4 values, each 3K)
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(3 << 10));
      ASSERT_OK(Put(Key(i * kNumPerFile + j), values[j]));
    }
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(2);
  ASSERT_EQ(2, NumTableFilesAtLevel(2));

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key((kNumFiles)*kNumPerFile + 1)));
  ASSERT_OK(db_->Flush(FlushOptions()));

  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));

  // The tombstone range is not broken up into multiple SSTs which may incur a
  // large compaction with L2.
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  std::vector<std::vector<FileMetaData>> files;
  ASSERT_OK(dbfull()->TEST_CompactRange(1, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));
}

TEST_F(DBRangeDelTest, OverlappedKeys) {
  const int kNumPerFile = 4;
  const int kNumFiles = 2;
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  options.target_file_size_base = 9 * 1024;
  options.max_compaction_bytes = 9 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  for (int i = 0; i < kNumFiles; ++i) {
    std::vector<std::string> values;
    // Write 12K (4 values, each 3K)
    for (int j = 0; j < kNumPerFile; j++) {
      values.push_back(rnd.RandomString(3 << 10));
      ASSERT_OK(Put(Key(i * kNumPerFile + j), values[j]));
    }
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(2);
  ASSERT_EQ(2, NumTableFilesAtLevel(2));

  for (int i = 1; i < kNumFiles * kNumPerFile + 1; i++) {
    ASSERT_OK(Put(Key(i), "0x123"));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // The key range is broken up into three SSTs to avoid a future big compaction
  // with the grandparent
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(3, NumTableFilesAtLevel(1));

  ASSERT_OK(dbfull()->TEST_CompactRange(1, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  // L1->L2 compaction size is limited to max_compaction_bytes
  ASSERT_EQ(3, NumTableFilesAtLevel(2));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));
}

TEST_F(DBRangeDelTest, IteratorRefresh) {
  // Refreshing an iterator after a range tombstone is added should cause the
  // deleted range of keys to disappear.
  for (bool sv_changed : {false, true}) {
    ASSERT_OK(db_->Put(WriteOptions(), "key1", "value1"));
    ASSERT_OK(db_->Put(WriteOptions(), "key2", "value2"));

    auto* iter = db_->NewIterator(ReadOptions());
    ASSERT_OK(iter->status());

    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               "key2", "key3"));

    if (sv_changed) {
      ASSERT_OK(db_->Flush(FlushOptions()));
    }

    ASSERT_OK(iter->Refresh());
    ASSERT_OK(iter->status());
    iter->SeekToFirst();
    ASSERT_EQ("key1", iter->key());
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());

    delete iter;
  }
}

void VerifyIteratorReachesEnd(InternalIterator* iter) {
  ASSERT_TRUE(!iter->Valid() && iter->status().ok());
}

void VerifyIteratorReachesEnd(Iterator* iter) {
  ASSERT_TRUE(!iter->Valid() && iter->status().ok());
}

TEST_F(DBRangeDelTest, IteratorReseek) {
  // Range tombstone triggers reseek (seeking to a range tombstone end key) in
  // merging iterator. Test set up:
  //    one memtable: range tombstone [0, 1)
  //    one immutable memtable: range tombstone [1, 2)
  //    one L0 file with range tombstone [2, 3)
  //    one L1 file with range tombstone [3, 4)
  // Seek(0) should trigger cascading reseeks at all levels below memtable.
  // Seek(1) should trigger cascading reseeks at all levels below immutable
  // memtable. SeekToFirst and SeekToLast trigger no reseek.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);
  // L1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(4)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  // L0
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(3)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  // Immutable memtable
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key(2)));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  std::string value;
  ASSERT_TRUE(dbfull()->GetProperty(db_->DefaultColumnFamily(),
                                    "rocksdb.num-immutable-mem-table", &value));
  ASSERT_EQ(1, std::stoi(value));
  // live memtable
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(1)));
  // this memtable is still active
  ASSERT_TRUE(dbfull()->GetProperty(db_->DefaultColumnFamily(),
                                    "rocksdb.num-immutable-mem-table", &value));
  ASSERT_EQ(1, std::stoi(value));

  auto iter = db_->NewIterator(ReadOptions());
  get_perf_context()->Reset();
  iter->Seek(Key(0));
  // Reseeked immutable memtable, L0 and L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 3);
  VerifyIteratorReachesEnd(iter);
  get_perf_context()->Reset();
  iter->SeekForPrev(Key(1));
  // Reseeked L0 and L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);
  VerifyIteratorReachesEnd(iter);
  get_perf_context()->Reset();
  iter->SeekToFirst();
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 0);
  VerifyIteratorReachesEnd(iter);
  iter->SeekToLast();
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 0);
  VerifyIteratorReachesEnd(iter);
  delete iter;
}

TEST_F(DBRangeDelTest, ReseekDuringNextAndPrev) {
  // Range tombstone triggers reseek during Next()/Prev() in merging iterator.
  // Test set up:
  //    memtable has: [0, 1) [2, 3)
  //    L0 has: 2
  //    L1 has: 1, 2, 3
  // Seek(0) will reseek to 1 for L0 and L1. Seek(1) will not trigger any
  // reseek. Then Next() determines 2 is covered by [2, 3), it will try to
  // reseek to 3 for L0 and L1. Similar story for Prev() and SeekForPrev() is
  // tested.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);
  // L1
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L0
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // Memtable
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(1)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(3)));

  auto iter = db_->NewIterator(ReadOptions());
  auto iter_test_forward = [&] {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(1));

    get_perf_context()->Reset();
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(3));
    // Reseeked L0 and L1
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);

    // Next to Prev
    get_perf_context()->Reset();
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(1));
    // Reseeked L0 and L1
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);

    // Prev to Next
    get_perf_context()->Reset();
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(3));
    // Reseeked L0 and L1
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);

    iter->Next();
    VerifyIteratorReachesEnd(iter);
  };

  get_perf_context()->Reset();
  iter->Seek(Key(0));
  // Reseeked L0 and L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);
  iter_test_forward();
  get_perf_context()->Reset();
  iter->Seek(Key(1));
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 0);
  iter_test_forward();

  get_perf_context()->Reset();
  iter->SeekForPrev(Key(2));
  // Reseeked L0 and L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);
  iter_test_forward();
  get_perf_context()->Reset();
  iter->SeekForPrev(Key(1));
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 0);
  iter_test_forward();

  get_perf_context()->Reset();
  iter->SeekToFirst();
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 0);
  iter_test_forward();

  iter->SeekToLast();
  iter->Prev();
  iter_test_forward();
  delete iter;
}

TEST_F(DBRangeDelTest, TombstoneFromCurrentLevel) {
  // Range tombstone triggers reseek when covering key from the same level.
  // in merging iterator. Test set up:
  //    memtable has: [0, 1)
  //    L0 has: [2, 3), 2
  //    L1 has: 1, 2, 3
  // Seek(0) will reseek to 1 for L0 and L1.
  // Then Next() will reseek to 3 for L1 since 2 in L0 is covered by [2, 3) in
  // L0.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;

  DestroyAndReopen(options);
  // L1
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L0
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(3)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // Memtable
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(1)));

  auto iter = db_->NewIterator(ReadOptions());
  get_perf_context()->Reset();
  iter->Seek(Key(0));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(1));
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 2);

  get_perf_context()->Reset();
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(3));
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 1);

  delete iter;
}

class TombstoneTestSstPartitioner : public SstPartitioner {
 public:
  const char* Name() const override { return "SingleKeySstPartitioner"; }

  PartitionerResult ShouldPartition(
      const PartitionerRequest& request) override {
    if (cmp->Compare(*request.current_user_key, DBTestBase::Key(5)) == 0) {
      return kRequired;
    } else {
      return kNotRequired;
    }
  }

  bool CanDoTrivialMove(const Slice& /*smallest_user_key*/,
                        const Slice& /*largest_user_key*/) override {
    return false;
  }

  const Comparator* cmp = BytewiseComparator();
};

class TombstoneTestSstPartitionerFactory : public SstPartitionerFactory {
 public:
  static const char* kClassName() {
    return "TombstoneTestSstPartitionerFactory";
  }
  const char* Name() const override { return kClassName(); }

  std::unique_ptr<SstPartitioner> CreatePartitioner(
      const SstPartitioner::Context& /* context */) const override {
    return std::unique_ptr<SstPartitioner>(new TombstoneTestSstPartitioner());
  }
};

TEST_F(DBRangeDelTest, TombstoneAcrossFileBoundary) {
  // Verify that a range tombstone across file boundary covers keys from older
  // levels. Test set up:
  //    L1_0: 1, 3, [2, 6)   L1_1: 5, 7, [2, 6) ([2, 6) is from compaction with
  //    L1_0) L2 has: 5
  // Seek(1) and then Next() should move the L1 level iterator to
  // L1_1. Check if 5 is returned after Next().
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 2 * 1024;
  options.max_compaction_bytes = 2 * 1024;

  // Make sure L1 files are split before "5"
  auto factory = std::make_shared<TombstoneTestSstPartitionerFactory>();
  options.sst_partitioner_factory = factory;

  DestroyAndReopen(options);

  Random rnd(301);
  // L2
  // the file should be smaller than max_compaction_bytes, otherwise the file
  // will be cut before 7.
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), rnd.RandomString(1 << 9)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_1
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(7), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(1 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), rnd.RandomString(1 << 10)));
  // Prevent keys being compacted away
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(6)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  get_perf_context()->Reset();
  iter->Seek(Key(1));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(1));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(7));
  // 1 reseek into L2 when key 5 in L2 is covered by [2, 6) from L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 1);

  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, NonOverlappingTombstonAtBoundary) {
  // Verify that a range tombstone across file boundary covers keys from older
  // levels.
  // Test set up:
  //    L1_0: 1, 3, [4, 7)         L1_1: 6, 8, [4, 7)
  //    L2: 5
  // L1_0's largest key: Key(6)@kMaxSequenceNumber with type kTypeRangeDeletion
  // Note that [4, 7) is at end of L1_0 and not overlapping with any point key
  // in L1_0. [4, 7) from L1_0 should cover 5 if sentinel in LevelIterator works
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 4 * 1024;
  DestroyAndReopen(options);

  Random rnd(301);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_1
  ASSERT_OK(db_->Put(WriteOptions(), Key(6), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(8), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), rnd.RandomString(4 << 10)));
  // Prevent keys being compacted away
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(7)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  InternalKey ik = InternalKey(Key(6), kMaxSequenceNumber, kTypeRangeDeletion);
  ASSERT_EQ(files[1][0].largest.Encode(), ik.Encode());

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(3));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(3));
  get_perf_context()->Reset();
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(8));
  // 1 reseek into L1 since 5 from L2 is covered by [4, 7) from L1
  ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 1);
  for (auto& k : {4, 5, 6}) {
    get_perf_context()->Reset();
    iter->Seek(Key(k));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), Key(8));
    // 1 reseek into L1
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count, 1);
  }
  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, OlderLevelHasNewerData) {
  // L1_0: 1, 3, [2, 7)   L1_1: 5, 6 at a newer sequence number than [2, 7)
  // Compact L1_1 to L2. Seek(3) should not skip 5 or 6.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;
  DestroyAndReopen(options);

  Random rnd(301);
  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), rnd.RandomString(4 << 10)));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(7)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L1_1
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(6), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  auto key = Key(6);
  Slice begin(key);
  EXPECT_OK(dbfull()->TEST_CompactRange(1, &begin, nullptr));
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(3));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(5));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key().ToString(), Key(6));
  delete iter;
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, LevelBoundaryDefinedByTombstone) {
  // L1 has: 1, 2, [4, 5)
  // L2 has: 4
  // Seek(3), which is over all points keys in L1, check whether
  // sentinel key from L1 works in this case.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;
  DestroyAndReopen(options);
  Random rnd(301);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(4), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  const Snapshot* snapshot = db_->GetSnapshot();
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(5)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(3));
  ASSERT_TRUE(!iter->Valid());
  ASSERT_OK(iter->status());

  get_perf_context()->Reset();
  iter->SeekForPrev(Key(5));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(2));
  db_->ReleaseSnapshot(snapshot);
  delete iter;
}

TEST_F(DBRangeDelTest, TombstoneOnlyFile) {
  // L1_0: 1, 2, L1_1: [3, 5)
  // L2: 3
  // Seek(2) then Next() should advance L1 iterator into L1_1.
  // If sentinel works with tombstone only file, it should cover the key in L2.
  // Similar story for SeekForPrev(4).
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;

  DestroyAndReopen(options);
  Random rnd(301);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(5)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(2));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(2));
  iter->Next();
  VerifyIteratorReachesEnd(iter);
  iter->SeekForPrev(Key(4));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(2));
  iter->Next();
  VerifyIteratorReachesEnd(iter);
  delete iter;
}

void VerifyIteratorKey(InternalIterator* iter,
                       const std::vector<std::string>& expected_keys,
                       bool forward = true) {
  for (auto& key : expected_keys) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->user_key(), key);
    if (forward) {
      iter->Next();
    } else {
      iter->Prev();
    }
  }
}

TEST_F(DBRangeDelTest, TombstoneOnlyLevel) {
  // L1 [3, 5)
  // L2 has: 3, 4
  // Any kind of iterator seek should skip 3 and 4 in L2.
  // L1 level iterator should produce sentinel key.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;

  DestroyAndReopen(options);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(4), "bar"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(5)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  get_perf_context()->Reset();
  uint64_t expected_reseek = 0;
  for (auto i = 0; i < 7; ++i) {
    iter->Seek(Key(i));
    VerifyIteratorReachesEnd(iter);
    if (i < 5) {
      ++expected_reseek;
    }
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count,
              expected_reseek);
    iter->SeekForPrev(Key(i));
    VerifyIteratorReachesEnd(iter);
    if (i > 2) {
      ++expected_reseek;
    }
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count,
              expected_reseek);
    iter->SeekToFirst();
    VerifyIteratorReachesEnd(iter);
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count,
              ++expected_reseek);
    iter->SeekToLast();
    VerifyIteratorReachesEnd(iter);
    ASSERT_EQ(get_perf_context()->internal_range_del_reseek_count,
              ++expected_reseek);
  }
  delete iter;

  // Check L1 LevelIterator behavior
  ColumnFamilyData* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd();
  SuperVersion* sv = cfd->GetSuperVersion();
  Arena arena;
  ReadOptions read_options;
  MergeIteratorBuilder merge_iter_builder(&cfd->internal_comparator(), &arena,
                                          false /* prefix seek */);
  InternalIterator* level_iter = sv->current->TEST_GetLevelIterator(
      read_options, &merge_iter_builder, 1 /* level */, true);
  // This is needed to make LevelIterator range tombstone aware
  auto miter = merge_iter_builder.Finish();
  auto k = Key(3);
  IterKey target;
  target.SetInternalKey(k, kMaxSequenceNumber, kValueTypeForSeek);
  level_iter->Seek(target.GetInternalKey());
  // sentinel key (file boundary as a fake key)
  VerifyIteratorKey(level_iter, {Key(5)});
  VerifyIteratorReachesEnd(level_iter);

  k = Key(5);
  target.SetInternalKey(k, 0, kValueTypeForSeekForPrev);
  level_iter->SeekForPrev(target.GetInternalKey());
  VerifyIteratorKey(level_iter, {Key(3)}, false);
  VerifyIteratorReachesEnd(level_iter);

  level_iter->SeekToFirst();
  VerifyIteratorKey(level_iter, {Key(5)});
  VerifyIteratorReachesEnd(level_iter);

  level_iter->SeekToLast();
  VerifyIteratorKey(level_iter, {Key(3)}, false);
  VerifyIteratorReachesEnd(level_iter);

  miter->~InternalIterator();
}

TEST_F(DBRangeDelTest, TombstoneOnlyWithOlderVisibleKey) {
  // L1: [3, 5)
  // L2: 2, 4, 5
  // 2 and 5 should be visible
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;

  DestroyAndReopen(options);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(4), "bar"));
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), "foobar"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // l1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(5)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  auto iter_test_backward = [&] {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(5));
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(2));
    iter->Prev();
    VerifyIteratorReachesEnd(iter);
  };
  auto iter_test_forward = [&] {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(2));
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(5));
    iter->Next();
    VerifyIteratorReachesEnd(iter);
  };
  iter->Seek(Key(4));
  iter_test_backward();
  iter->SeekForPrev(Key(4));
  iter->Next();
  iter_test_backward();

  iter->Seek(Key(4));
  iter->Prev();
  iter_test_forward();
  iter->SeekForPrev(Key(4));
  iter_test_forward();

  iter->SeekToFirst();
  iter_test_forward();
  iter->SeekToLast();
  iter_test_backward();

  delete iter;
}

TEST_F(DBRangeDelTest, TombstoneSentinelDirectionChange) {
  // L1: 7
  // L2: [4, 6)
  // L3: 4
  // Seek(5) will have sentinel key 6 at the top of minHeap in merging iterator.
  //  then do a prev, how would sentinel work?
  // Redo the test after Put(5) into L1 so that there is a visible key in range
  // [4, 6).
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;

  DestroyAndReopen(options);
  // L3
  ASSERT_OK(db_->Put(WriteOptions(), Key(4), "bar"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(3);
  ASSERT_EQ(1, NumTableFilesAtLevel(3));
  // L2
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(6)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1
  ASSERT_OK(db_->Put(WriteOptions(), Key(7), "foobar"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(5));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(7));
  iter->Prev();
  ASSERT_TRUE(!iter->Valid() && iter->status().ok());
  delete iter;

  ASSERT_OK(db_->Put(WriteOptions(), Key(5), "foobar"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  iter = db_->NewIterator(ReadOptions());
  iter->Seek(Key(5));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(5));
  iter->Prev();
  ASSERT_TRUE(!iter->Valid() && iter->status().ok());
  delete iter;
}

// Right sentinel tested in many test cases above
TEST_F(DBRangeDelTest, LeftSentinelKeyTest) {
  // L1_0: 0, 1    L1_1: [2, 3), 5
  // L2: 2
  // SeekForPrev(4) should give 1 due to sentinel key keeping [2, 3) alive.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;
  options.max_compaction_bytes = 2048;

  DestroyAndReopen(options);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_0
  Random rnd(301);
  ASSERT_OK(db_->Put(WriteOptions(), Key(0), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L1_1
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), "bar"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(3)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  iter->SeekForPrev(Key(4));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(1));
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(0));
  iter->Prev();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_OK(iter->status());
  delete iter;
}

TEST_F(DBRangeDelTest, LeftSentinelKeyTestWithNewerKey) {
  // L1_0: 1, 2 newer than L1_1,    L1_1: [2, 4), 5
  // L2: 3
  // SeekForPrev(4) then Prev() should give 2 and then 1.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;
  options.max_compaction_bytes = 3 * 1024;

  DestroyAndReopen(options);
  // L2
  ASSERT_OK(db_->Put(WriteOptions(), Key(3), "foo"));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1_1
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), "bar"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(4)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L1_0
  Random rnd(301);
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), rnd.RandomString(4 << 10)));
  // Used to verify sequence number of iterator key later.
  auto seq = dbfull()->TEST_GetLastVisibleSequence();
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  Arena arena;
  InternalKeyComparator icmp(options.comparator);
  ReadOptions read_options;
  ScopedArenaPtr<InternalIterator> iter;
  iter.reset(
      dbfull()->NewInternalIterator(read_options, &arena, kMaxSequenceNumber));

  auto k = Key(4);
  IterKey target;
  target.SetInternalKey(k, 0 /* sequence_number */, kValueTypeForSeekForPrev);
  iter->SeekForPrev(target.GetInternalKey());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->user_key(), Key(2));
  SequenceNumber actual_seq;
  ValueType type;
  UnPackSequenceAndType(ExtractInternalKeyFooter(iter->key()), &actual_seq,
                        &type);
  ASSERT_EQ(seq, actual_seq);
  // might as well check type
  ASSERT_EQ(type, kTypeValue);

  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->user_key(), Key(1));
  iter->Prev();
  ASSERT_TRUE(!iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBRangeDelTest, SentinelKeyCommonCaseTest) {
  // L1 has 3 files
  // L1_0: 1, 2     L1_1: [3, 4) 5, 6, [7, 8)     L1_2: 9
  // Check iterator operations on LevelIterator.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.target_file_size_base = 3 * 1024;

  DestroyAndReopen(options);
  Random rnd(301);
  // L1_0
  ASSERT_OK(db_->Put(WriteOptions(), Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(2), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  // L1_1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(4)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(5), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Put(WriteOptions(), Key(6), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(7),
                             Key(8)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));

  // L1_2
  ASSERT_OK(db_->Put(WriteOptions(), Key(9), rnd.RandomString(4 << 10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(3, NumTableFilesAtLevel(1));

  ColumnFamilyData* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd();
  SuperVersion* sv = cfd->GetSuperVersion();
  Arena arena;
  ReadOptions read_options;
  MergeIteratorBuilder merge_iter_builder(&cfd->internal_comparator(), &arena,
                                          false /* prefix seek */);
  InternalIterator* level_iter = sv->current->TEST_GetLevelIterator(
      read_options, &merge_iter_builder, 1 /* level */, true);
  // This is needed to make LevelIterator range tombstone aware
  auto miter = merge_iter_builder.Finish();
  auto k = Key(7);
  IterKey target;
  target.SetInternalKey(k, kMaxSequenceNumber, kValueTypeForSeek);
  level_iter->Seek(target.GetInternalKey());
  // Key(8) is L1_1's sentinel key. L1_2 is the last file and has no range
  // tombstones, so no sentinel key follows Key(9).
  VerifyIteratorKey(level_iter, {Key(8), Key(9)});
  ASSERT_TRUE(!level_iter->Valid() && level_iter->status().ok());

  k = Key(6);
  target.SetInternalKey(k, kMaxSequenceNumber, kValueTypeForSeek);
  level_iter->Seek(target.GetInternalKey());
  VerifyIteratorKey(level_iter, {Key(6), Key(8), Key(9)});
  ASSERT_TRUE(!level_iter->Valid() && level_iter->status().ok());

  k = Key(4);
  target.SetInternalKey(k, 0, kValueTypeForSeekForPrev);
  level_iter->SeekForPrev(target.GetInternalKey());
  VerifyIteratorKey(level_iter, {Key(3), Key(2), Key(1), Key(1)}, false);
  ASSERT_TRUE(!level_iter->Valid() && level_iter->status().ok());

  k = Key(5);
  target.SetInternalKey(k, 0, kValueTypeForSeekForPrev);
  level_iter->SeekForPrev(target.GetInternalKey());
  VerifyIteratorKey(level_iter, {Key(5), Key(3), Key(2), Key(1), Key(1)},
                    false);

  level_iter->SeekToFirst();
  VerifyIteratorKey(level_iter,
                    {Key(1), Key(2), Key(2), Key(5), Key(6), Key(8), Key(9)});
  ASSERT_TRUE(!level_iter->Valid() && level_iter->status().ok());

  level_iter->SeekToLast();
  VerifyIteratorKey(
      level_iter,
      {Key(9), Key(9), Key(6), Key(5), Key(3), Key(2), Key(1), Key(1)}, false);
  ASSERT_TRUE(!level_iter->Valid() && level_iter->status().ok());

  miter->~InternalIterator();
}

TEST_F(DBRangeDelTest, PrefixSentinelKey) {
  // L1: ['aaaa', 'aaad'), 'bbbb'
  // L2: 'aaac', 'aaae'
  // Prefix extracts first 3 chars
  // Seek('aaab') should give 'aaae' as first key.
  // This is to test a previous bug where prefix seek sees there is no prefix in
  // the SST file, and will just set file iter to null in LevelIterator and may
  // just skip to the next SST file. But in this case, we should keep the file's
  // tombstone alive.
  Options options = CurrentOptions();
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(3));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  Random rnd(301);

  // L2:
  ASSERT_OK(db_->Put(WriteOptions(), "aaac", rnd.RandomString(10)));
  ASSERT_OK(db_->Put(WriteOptions(), "aaae", rnd.RandomString(10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(2);
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  // L1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "aaaa",
                             "aaad"));
  ASSERT_OK(db_->Put(WriteOptions(), "bbbb", rnd.RandomString(10)));
  ASSERT_OK(db_->Flush(FlushOptions()));
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));

  auto iter = db_->NewIterator(ReadOptions());
  iter->Seek("aaab");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "aaae");
  delete iter;
}

namespace {
Options PrefixFilterOptions(const Options& base) {
  Options options = base;
  options.disable_auto_compactions = true;
  options.prefix_extractor.reset(NewFixedPrefixTransform(4));
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  return options;
}

// Scans the whole DB from SeekToFirst() (or SeekToLast() if !forward).
std::vector<std::string> ScanAllKeys(DB* db, const ReadOptions& ro,
                                     bool forward) {
  std::vector<std::string> keys;
  std::unique_ptr<Iterator> iter(db->NewIterator(ro));
  if (forward) {
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
  } else {
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      keys.push_back(iter->key().ToString());
    }
  }
  EXPECT_OK(iter->status());
  return keys;
}
}  // namespace

// Older data with prefixes aaaa, kkkk and xxxx only; newer tombstones whose
// boundary keys have prefixes cccc and pppp, which the older data lacks.
class DBRangeDelCrossPrefixTest : public DBRangeDelTest {
 protected:
  void Populate(const Options& options, int older_level) {
    DestroyAndReopen(options);
    ASSERT_OK(Put("aaaa1", "v"));
    ASSERT_OK(Put("kkkk1", "v"));
    ASSERT_OK(Put("kkkk5", "v"));
    ASSERT_OK(Put("xxxx1", "v"));
    ASSERT_OK(Flush());
    if (older_level > 0) {
      MoveFilesToLevel(older_level);
      ASSERT_EQ(1, NumTableFilesAtLevel(older_level));
    }
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               "aaaa", "cccc2"));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               "pppp", "zzzz"));
  }
  const std::vector<std::string> kLiveKeys = {"kkkk1", "kkkk5"};
  const std::vector<std::string> kLiveKeysReversed = {"kkkk5", "kkkk1"};
};

TEST_F(DBRangeDelCrossPrefixTest, PrefixSameAsStartOptInRequiresSeekPrefix) {
  // Under prefix_seek_opt_in_only, a prefix_same_as_start scan must take its
  // prefix from an in-domain seek key, with or without bounds. With upper
  // bound "kkkl", SeekToLast() would otherwise take prefix "kkkl" from the
  // bound and return no keys.
  Options options = PrefixFilterOptions(CurrentOptions());
  options.prefix_seek_opt_in_only = true;
  Populate(options, /*older_level=*/1);

  const Slice lower_bound("kkkk");
  // The immediate successor of prefix "kkkk".
  const Slice upper_bound("kkkl");
  for (bool with_bounds : {false, true}) {
    SCOPED_TRACE(with_bounds ? "with bounds" : "without bounds");
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    if (with_bounds) {
      ro.iterate_lower_bound = &lower_bound;
      ro.iterate_upper_bound = &upper_bound;
    }
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekToFirst();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsNotSupported());
    iter->SeekToLast();
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsNotSupported());
    // "kkk" is shorter than the 4-byte prefix, so it is out of domain.
    iter->Seek("kkk");
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());
    iter->SeekForPrev("kkk");
    ASSERT_FALSE(iter->Valid());
    ASSERT_TRUE(iter->status().IsInvalidArgument());

    // Seek() and SeekForPrev() to a key in the prefix still work.
    std::vector<std::string> keys;
    for (iter->Seek("kkkk"); iter->Valid(); iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kLiveKeys, keys);
    keys.clear();
    for (iter->SeekForPrev("kkkk9"); iter->Valid(); iter->Prev()) {
      keys.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(kLiveKeysReversed, keys);
  }

  // Total order and auto_prefix_mode iterators are not affected.
  ReadOptions total_order;
  ASSERT_EQ(kLiveKeys, ScanAllKeys(db_.get(), total_order, /*forward=*/true));
  ReadOptions auto_prefix;
  auto_prefix.auto_prefix_mode = true;
  ASSERT_EQ(kLiveKeys, ScanAllKeys(db_.get(), auto_prefix, /*forward=*/true));
}

TEST_F(DBRangeDelCrossPrefixTest, AutoPrefixModeFullScanCrossPrefixTombstone) {
  ReadOptions auto_prefix;
  auto_prefix.auto_prefix_mode = true;
  for (int older_level : {0, 1}) {
    SCOPED_TRACE("older_level=" + std::to_string(older_level));
    Populate(PrefixFilterOptions(CurrentOptions()), older_level);
    ASSERT_EQ(kLiveKeys, ScanAllKeys(db_.get(), auto_prefix, /*forward=*/true));
    ASSERT_EQ(kLiveKeysReversed,
              ScanAllKeys(db_.get(), auto_prefix, /*forward=*/false));
  }
}

TEST_F(DBRangeDelTest, PrefixSameAsStartUnboundedScanNoRangeConversion) {
  // A prefix_same_as_start scan with no prefix to bound it (unbounded
  // SeekToFirst(), or a seek target outside the prefix extractor's domain) can
  // skip live keys, so it must not convert point deletes into a range
  // tombstone.
  Options options = PrefixFilterOptions(CurrentOptions());
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  ASSERT_OK(Put("kkkk1", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(Delete("aaaa1"));
  ASSERT_OK(Delete("aaaa2"));
  ASSERT_OK(Delete("aaaa3"));

  ReadOptions ro;
  ro.prefix_same_as_start = true;
  for (bool seek_to_first : {true, false}) {
    SCOPED_TRACE(seek_to_first ? "SeekToFirst" : "out-of-domain Seek");
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    if (seek_to_first) {
      iter->SeekToFirst();
    } else {
      // "aaa" is shorter than the 4-byte prefix, so it is out of domain.
      iter->Seek("aaa");
    }
    ASSERT_OK(iter->status());
    ASSERT_EQ(0, options.statistics->getTickerCount(
                     READ_PATH_RANGE_TOMBSTONES_INSERTED));
  }
  // A scan started by an in-domain Seek() still converts the same deletes.
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->Seek("aaaa");
    ASSERT_OK(iter->status());
    ASSERT_FALSE(iter->Valid());
  }
  ASSERT_EQ(1, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
}

TEST_F(DBRangeDelTest, UnorderedWriteRangeConversionKeepsPendingWrite) {
  // With unordered_write, a write publishes its sequence number before it
  // inserts into the memtable. In this test, "b1", "b2", "b4" and "b5" are
  // deleted, and a writer of "b3" is paused after it publishes its sequence
  // number and before it inserts. The test then writes "d", so a new scan
  // reads at a sequence number above the one of "b3". The scan does not see
  // "b3", so it sees the four deletes as adjacent point tombstones with no live
  // key between them (a run). A range tombstone over that run would get the
  // scan's sequence number, so every read at that sequence number or higher
  // would miss "b3", also after the insert of "b3" finishes. With
  // unordered_write the scan inserts no converted range tombstone.
  Options options = CurrentOptions();
  options.unordered_write = true;
  // With a threshold of 2, a conversion of the four deletes would insert
  // ["b1", "c"), which covers "b3".
  options.min_tombstones_for_range_conversion = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  ASSERT_OK(Put("a", "va"));
  ASSERT_OK(Put("c", "vc"));
  for (const char* k : {"b1", "b2", "b4", "b5"}) {
    ASSERT_OK(Delete(k));
  }

  // Only the "b3" writer stops in the callback. The test thread's own write
  // below takes the same code path and must not stop.
  std::atomic<std::thread::id> paused_writer{};
  std::promise<void> published;
  std::promise<void> scan_done;
  std::shared_future<void> scan_done_future = scan_done.get_future().share();
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::WriteImpl:BeforeUnorderedWriteMemtable", [&](void*) {
        if (std::this_thread::get_id() == paused_writer.load()) {
          published.set_value();
          scan_done_future.wait();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();

  {
    port::Thread writer([&] {
      paused_writer.store(std::this_thread::get_id());
      ASSERT_OK(Put("b3", "v3"));
    });
    // This Defer releases and joins the writer, even when an assertion below
    // fails.
    Defer release_writer([&] {
      scan_done.set_value();
      writer.join();
    });
    // A bounded wait: the test fails instead of hanging if the writer never
    // reaches the callback.
    ASSERT_EQ(std::future_status::ready,
              published.get_future().wait_for(std::chrono::minutes(5)));
    // Write "d", so the iterator below gets a read sequence number above the
    // pending "b3" write's. A converted range tombstone would get the scan's
    // read sequence number, so it would cover the pending write.
    ASSERT_OK(Put("d", "vd"));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    std::vector<std::string> keys;
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
    // "b3" is not in the memtable yet, so the scan cannot see it.
    ASSERT_EQ((std::vector<std::string>{"a", "c", "d"}), keys);
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();

  // "b3" finished its write, so every new read must see it.
  ASSERT_EQ("v3", Get("b3"));
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek("b");
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("b3", iter->key());
  }
  // No conversion was attempted: nothing was inserted or discarded.
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_DISCARDED));
}

TEST_F(DBRangeDelTest, RefreshMemtableIter) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ReadOptions ro;
  ro.read_tier = kMemtableTier;
  std::unique_ptr<Iterator> iter{db_->NewIterator(ro)};
  ASSERT_OK(Flush());
  // First refresh reinits iter, which had a bug where
  // iter.memtable_range_tombstone_iter_ was not set to nullptr, and caused
  // subsequent refresh to double free.
  ASSERT_OK(iter->Refresh());
  ASSERT_OK(iter->Refresh());
}

TEST_F(DBRangeDelTest, RangeTombstoneRespectIterateUpperBound) {
  // Memtable: a, [b, bz)
  // Do a Seek on `a` with iterate_upper_bound being az
  // range tombstone [b, bz) should not be processed (added to and
  // popped from the min_heap in MergingIterator).
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);

  ASSERT_OK(Put("a", "bar"));
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", "bz"));

  // I could not find a cleaner way to test this without relying on
  // implementation detail. Tried to test the value of
  // `internal_range_del_reseek_count` but that did not work
  // since BlockBasedTable iterator becomes !Valid() when point key
  // is out of bound and that reseek only happens when a point key
  // is covered by some range tombstone.
  SyncPoint::GetInstance()->SetCallBack("MergeIterator::PopDeleteRangeStart",
                                        [](void*) {
                                          // there should not be any range
                                          // tombstone in the heap.
                                          FAIL();
                                        });
  SyncPoint::GetInstance()->EnableProcessing();

  ReadOptions read_opts;
  std::string upper_bound = "az";
  Slice upper_bound_slice = upper_bound;
  read_opts.iterate_upper_bound = &upper_bound_slice;
  std::unique_ptr<Iterator> iter{db_->NewIterator(read_opts)};
  iter->Seek("a");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "a");
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBRangeDelTest, RangetombesoneCompensateFilesize) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  DestroyAndReopen(opts);

  std::vector<std::string> values;
  Random rnd(301);
  // file in L2
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("a", values.back()));
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("b", values.back()));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  uint64_t l2_size = 0;
  ASSERT_OK(Size("a", "c", 0 /* cf */, &l2_size));
  ASSERT_GT(l2_size, 0);
  // file in L1
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("d", values.back()));
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("e", values.back()));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  uint64_t l1_size = 0;
  ASSERT_OK(Size("d", "f", 0 /* cf */, &l1_size));
  ASSERT_GT(l1_size, 0);

  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "f"));
  ASSERT_OK(Flush());
  // Range deletion compensated size computed during flush time
  std::vector<std::vector<FileMetaData>> level_to_files;
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 1);
  ASSERT_EQ(level_to_files[0][0].compensated_range_deletion_size,
            l1_size + l2_size);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, 0);
  ASSERT_EQ(level_to_files[2].size(), 1);
  ASSERT_EQ(level_to_files[2][0].compensated_range_deletion_size, 0);

  // Range deletion compensated size computed during compaction time
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  ASSERT_EQ(NumTableFilesAtLevel(0), 0);
  ASSERT_EQ(NumTableFilesAtLevel(1), 1);
  ASSERT_EQ(NumTableFilesAtLevel(2), 1);
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, l2_size);
  ASSERT_EQ(level_to_files[2].size(), 1);
  ASSERT_EQ(level_to_files[2][0].compensated_range_deletion_size, 0);
}

TEST_F(DBRangeDelTest, CompensatedSizeCountsEmptyStartKeyOnce) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  DestroyAndReopen(opts);

  Random rnd(301);
  ASSERT_OK(Put("a", rnd.RandomString(1 << 10)));
  ASSERT_OK(Put("b", rnd.RandomString(1 << 10)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  // The snapshot keeps both range tombstones, so the flush and the compaction
  // output two tombstone fragments that start at the empty user key.
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "", "c"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "", "c"));
  ASSERT_OK(Flush());

  std::vector<std::vector<FileMetaData>> level_to_files;
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 1);
  ASSERT_EQ(level_to_files[2].size(), 1);
  const uint64_t l2_size = level_to_files[2][0].fd.GetFileSize();
  ASSERT_GT(l2_size, 0);
  // Computed at flush time
  ASSERT_EQ(level_to_files[0][0].compensated_range_deletion_size, l2_size);

  // Computed at compaction time
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 0);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, l2_size);
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, RangetombesoneCompensateFilesizePersistDuringReopen) {
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  DestroyAndReopen(opts);

  std::vector<std::string> values;
  Random rnd(301);
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("a", values.back()));
  values.push_back(rnd.RandomString(1 << 10));
  ASSERT_OK(Put("b", values.back()));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "c"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "a", "z"));
  ASSERT_OK(Flush());

  std::vector<std::vector<FileMetaData>> level_to_files;
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 1);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[2].size(), 1);
  uint64_t l2_size = level_to_files[2][0].fd.GetFileSize();
  uint64_t l1_size = level_to_files[1][0].fd.GetFileSize();
  ASSERT_GT(l2_size, 0);
  ASSERT_GT(l1_size, 0);
  ASSERT_EQ(level_to_files[0][0].compensated_range_deletion_size,
            l1_size + l2_size);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, l2_size);

  Reopen(opts);
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 1);
  ASSERT_EQ(level_to_files[0][0].compensated_range_deletion_size,
            l1_size + l2_size);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, l2_size);
}

TEST_F(DBRangeDelTest, SingleKeyFile) {
  // Test for a bug fix where a range tombstone could be added
  // to an SST file while is not within the file's key range.
  // Create 3 files in L0 and then compact them to L1 where all keys have the
  // same user key `Key(2)`.
  // L0_0: Key(2)@5
  // L0_1: Key(2)@4
  // L0_2: Key(2)@3, range tombstone [Key(2), Key(5))@2
  //
  // After compaction, the first output file contains Key(2)@5 and Key(2)@4.
  // Before fix, the range tombstone [Key(2), Key(5))@2 would be added to this
  // file during compaction, but it is not in this file's key range.
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.target_file_size_base = 1 << 10;
  DestroyAndReopen(opts);

  // prevent range tombstone drop
  std::vector<const Snapshot*> snapshots;
  snapshots.push_back(db_->GetSnapshot());

  // write a key to bottommost file so the compactions below
  // are not bottommost compactions and will calculate
  // compensated range tombstone size. Before bug fix, an assert would fail
  // during this process.
  Random rnd(301);
  ASSERT_OK(Put(Key(2), rnd.RandomString(8 << 10)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(5)));
  snapshots.push_back(db_->GetSnapshot());
  std::vector<std::string> values;

  values.push_back(rnd.RandomString(8 << 10));
  ASSERT_OK(Put(Key(2), rnd.RandomString(8 << 10)));
  snapshots.push_back(db_->GetSnapshot());
  ASSERT_OK(Flush());

  ASSERT_OK(Put(Key(2), rnd.RandomString(8 << 10)));
  snapshots.push_back(db_->GetSnapshot());
  ASSERT_OK(Flush());

  ASSERT_OK(Put(Key(2), rnd.RandomString(8 << 10)));
  snapshots.push_back(db_->GetSnapshot());
  ASSERT_OK(Flush());

  ASSERT_EQ(NumTableFilesAtLevel(0), 3);
  CompactRangeOptions co;
  co.bottommost_level_compaction = BottommostLevelCompaction::kForce;

  ASSERT_OK(dbfull()->RunManualCompaction(
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd(),
      0, 1, co, nullptr, nullptr, true, true,
      std::numeric_limits<uint64_t>::max() /*max_file_num_to_ignore*/,
      "" /*trim_ts*/));

  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  ASSERT_EQ(files[1][0].largest.Encode(),
            InternalKey(Key(2), 4, kTypeValue).Encode());

  for (const auto s : snapshots) {
    db_->ReleaseSnapshot(s);
  }
}

TEST_F(DBRangeDelTest, DoubleCountRangeTombstoneCompensatedSize) {
  // Test for a bug fix if a file has multiple range tombstones
  // with same start and end key but with different sequence numbers,
  // we should only calculate compensated range tombstone size
  // for one of them.
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  DestroyAndReopen(opts);

  std::vector<std::string> values;
  Random rnd(301);
  // file in L2
  ASSERT_OK(Put(Key(1), rnd.RandomString(1 << 10)));
  ASSERT_OK(Put(Key(2), rnd.RandomString(1 << 10)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  uint64_t l2_size = 0;
  ASSERT_OK(Size(Key(1), Key(3), 0 /* cf */, &l2_size));
  ASSERT_GT(l2_size, 0);

  // file in L1
  ASSERT_OK(Put(Key(3), rnd.RandomString(1 << 10)));
  ASSERT_OK(Put(Key(4), rnd.RandomString(1 << 10)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  uint64_t l1_size = 0;
  ASSERT_OK(Size(Key(3), Key(5), 0 /* cf */, &l1_size));
  ASSERT_GT(l1_size, 0);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key(5)));
  // so that the range tombstone above is not dropped
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(1),
                             Key(5)));
  ASSERT_OK(Flush());
  // Range deletion compensated size computed during flush time
  std::vector<std::vector<FileMetaData>> level_to_files;
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[0].size(), 1);
  // instead of 2 * (l1_size + l2_size)
  ASSERT_EQ(level_to_files[0][0].compensated_range_deletion_size,
            l1_size + l2_size);

  // Range deletion compensated size computed during compaction time
  ASSERT_OK(dbfull()->TEST_CompactRange(0, nullptr, nullptr, nullptr,
                                        true /* disallow_trivial_move */));
  dbfull()->TEST_GetFilesMetaData(dbfull()->DefaultColumnFamily(),
                                  &level_to_files);
  ASSERT_EQ(level_to_files[1].size(), 1);
  ASSERT_EQ(level_to_files[1][0].compensated_range_deletion_size, l2_size);
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, AddRangeDelsSameLowerAndUpperBound) {
  // Test for an edge case where CompactionOutputs::AddRangeDels()
  // is called with an empty range: `range_tombstone_lower_bound_` is not empty
  // and have the same user_key and sequence number as `next_table_min_key.
  // This used to cause file's smallest and largest key to be incorrectly set
  // such that smallest > largest, and fail some assertions in iterator and/or
  // assertion in VersionSet::ApproximateSize().
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.target_file_size_base = 1 << 10;
  DestroyAndReopen(opts);

  Random rnd(301);
  // Create file at bottommost level so the manual compaction below is
  // non-bottommost level and goes through code path in
  // versions->ApproximateSize() to calculate compensated range tombstone size
  ASSERT_OK(Put(Key(1), "v1"));
  ASSERT_OK(Put(Key(4), "v2"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ASSERT_OK(Put(Key(1), rnd.RandomString(4 << 10)));
  ASSERT_OK(Put(Key(3), rnd.RandomString(4 << 10)));
  // So Key(3) does not get dropped.
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(4)));
  ASSERT_OK(Flush());

  ASSERT_OK(Put(Key(3), rnd.RandomString(4 << 10)));
  ASSERT_OK(Put(Key(4), rnd.RandomString(4 << 10)));
  ASSERT_OK(Flush());

  MoveFilesToLevel(1);
  // Each file will have two keys, with Key(3) straddle between two files.
  // File 1: Key(1)@1, Key(3)@6, DeleteRange ends at Key(3)@6
  // File 2: Key(3)@4, Key(4)@7, DeleteRange start from Key(3)@4
  ASSERT_EQ(NumTableFilesAtLevel(1), 2);
  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  ASSERT_EQ(files[1][0].largest.Encode(),
            InternalKey(Key(3), 6, kTypeValue).Encode());
  ASSERT_EQ(files[1][1].smallest.Encode(),
            InternalKey(Key(3), 4, kTypeValue).Encode());

  // Manually update compaction output file cutting decisions
  // to cut before range tombstone sentinel Key(3)@4
  // and the point key Key(3)@4 itself
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionOutputs::ShouldStopBefore::manual_decision", [opts](void* p) {
        auto* pair = (std::pair<bool*, const Slice>*)p;
        if ((opts.comparator->Compare(ExtractUserKey(pair->second), Key(3)) ==
             0) &&
            (GetInternalKeySeqno(pair->second) <= 4)) {
          *(pair->first) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::string begin_key = Key(0);
  std::string end_key = Key(5);
  Slice begin_slice{begin_key};
  Slice end_slice{end_key};
  ASSERT_OK(dbfull()->RunManualCompaction(
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd(),
      1, 2, CompactRangeOptions(), &begin_slice, &end_slice, true,
      true /* disallow_trivial_move */,
      std::numeric_limits<uint64_t>::max() /*max_file_num_to_ignore*/,
      "" /*trim_ts*/));
  // iterate through to check if any assertion breaks
  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  iter->SeekToFirst();
  std::vector<int> expected{1, 3, 4};
  for (auto i : expected) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(i));
    iter->Next();
  }
  ASSERT_TRUE(iter->status().ok() && !iter->Valid());
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, AddRangeDelsSingleUserKeyTombstoneOnlyFile) {
  // Test for an edge case where CompactionOutputs::AddRangeDels()
  // is called with an SST file that has no point keys, and that
  // the lower bound and upper bound have the same user key.
  // This could cause a file's smallest and largest key to be incorrectly set
  // such that smallest > largest, and fail some assertions in iterator and/or
  // assertion in VersionSet::ApproximateSize().
  Options opts = CurrentOptions();
  opts.disable_auto_compactions = true;
  opts.target_file_size_base = 1 << 10;
  DestroyAndReopen(opts);

  Random rnd(301);
  // Create file at bottommost level so the manual compaction below is
  // non-bottommost level and goes through code path like compensate range
  // tombstone size.
  ASSERT_OK(Put(Key(1), "v1"));
  ASSERT_OK(Put(Key(4), "v2"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);

  ASSERT_OK(Put(Key(1), rnd.RandomString(10)));
  // Key(3)@4
  ASSERT_OK(Put(Key(3), rnd.RandomString(10)));
  const Snapshot* snapshot1 = db_->GetSnapshot();
  // Key(3)@5
  ASSERT_OK(Put(Key(3), rnd.RandomString(10)));
  const Snapshot* snapshot2 = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(2),
                             Key(4)));
  // Key(3)@7
  ASSERT_OK(Put(Key(3), rnd.RandomString(10)));
  ASSERT_OK(Flush());

  // L0 -> L1 compaction: cut output into two files:
  // File 1: Key(1), Key(3)@7, Range tombstone ends at Key(3)@7
  // File 2: Key(3)@5, Key(3)@4, Range tombstone starts from Key(3)@5
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionOutputs::ShouldStopBefore::manual_decision", [opts](void* p) {
        auto* pair = (std::pair<bool*, const Slice>*)p;
        if ((opts.comparator->Compare(ExtractUserKey(pair->second), Key(3)) ==
             0) &&
            (GetInternalKeySeqno(pair->second) <= 6)) {
          *(pair->first) = true;
          SyncPoint::GetInstance()->DisableProcessing();
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::string begin_key = Key(0);
  std::string end_key = Key(5);
  Slice begin_slice{begin_key};
  Slice end_slice{end_key};
  ASSERT_OK(dbfull()->RunManualCompaction(
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd(),
      0, 1, CompactRangeOptions(), &begin_slice, &end_slice, true,
      true /* disallow_trivial_move */,
      std::numeric_limits<uint64_t>::max() /*max_file_num_to_ignore*/,
      "" /*trim_ts*/));
  ASSERT_EQ(NumTableFilesAtLevel(1), 2);

  // L1 -> L2 compaction, drop the snapshot protecting Key(3)@5.
  // Let ShouldStopBefore() return true for Key(3)@5 (delete range sentinel)
  // and Key(3)@4.
  // Output should have two files:
  // File 1: Key(1), Key(3)@7, range tombstone ends at Key(3)@7
  // File dropped: range tombstone only file (from Key(3)@5 to Key(3)@4)
  // File 2: Range tombstone starting from Key(3)@4, Key(3)@4
  db_->ReleaseSnapshot(snapshot2);
  SyncPoint::GetInstance()->SetCallBack(
      "CompactionOutputs::ShouldStopBefore::manual_decision", [opts](void* p) {
        auto* pair = (std::pair<bool*, const Slice>*)p;
        if ((opts.comparator->Compare(ExtractUserKey(pair->second), Key(3)) ==
             0) &&
            (GetInternalKeySeqno(pair->second) <= 6)) {
          *(pair->first) = true;
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_OK(dbfull()->RunManualCompaction(
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd(),
      1, 2, CompactRangeOptions(), &begin_slice, &end_slice, true,
      true /* disallow_trivial_move */,
      std::numeric_limits<uint64_t>::max() /*max_file_num_to_ignore*/,
      "" /*trim_ts*/));
  ASSERT_EQ(NumTableFilesAtLevel(2), 2);
  // iterate through to check if any assertion breaks
  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  iter->SeekToFirst();
  std::vector<int> expected{1, 3, 4};
  for (auto i : expected) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(i));
    iter->Next();
  }
  ASSERT_TRUE(iter->status().ok() && !iter->Valid());
  db_->ReleaseSnapshot(snapshot1);
}

TEST_F(DBRangeDelTest, NonBottommostCompactionDropRangetombstone) {
  // L0: file 1: [DeleteRange[4, 5)], file 2: [3, 6, DeleteRange[8, 9)]
  // L6 file 1: [2, 3], file 2: [7, 8]
  // When compacting the two L0 files to L1, the compaction is non-bottommost
  // since the compaction key range overlaps with L6 file 1. The range tombstone
  // [4, 5) should be dropped since it does not overlap with any file in lower
  // levels. The range tombstone [8, 9) should not be dropped.
  Options opts = CurrentOptions();
  opts.level_compaction_dynamic_level_bytes = false;
  opts.num_levels = 7;
  opts.level0_file_num_compaction_trigger = 3;
  DestroyAndReopen(opts);

  Random rnd(301);
  // L6 file 1
  ASSERT_OK(Put(Key(2), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(3), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  // L6 file 2
  ASSERT_OK(Put(Key(7), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(8), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);
  ASSERT_EQ(NumTableFilesAtLevel(6), 2);
  // L0 file 1
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(5)));
  ASSERT_OK(Flush());
  // L0 file 2
  ASSERT_OK(Put(Key(3), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(6), rnd.RandomString(100)));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(8),
                             Key(9)));
  ASSERT_OK(Flush());
  // nothing is dropped during flush
  std::string property;
  db_->GetProperty(DB::Properties::kAggregatedTableProperties, &property);
  TableProperties output_tp;
  ParseTablePropertiesString(property, &output_tp);
  ASSERT_EQ(output_tp.num_range_deletions, 2);
  // Add one more L0 file to trigger L0->L1 compaction
  ASSERT_OK(Put(Key(1), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(9), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  ASSERT_OK(dbfull()->TEST_WaitForCompact());
  ASSERT_EQ(NumTableFilesAtLevel(1), 1);
  db_->GetProperty(DB::Properties::kAggregatedTableProperties, &property);
  ParseTablePropertiesString(property, &output_tp);
  ASSERT_EQ(output_tp.num_range_deletions, 1);

  // Now create a snapshot protected range tombstone [4, 5), it should not
  // be dropped.
  ASSERT_OK(Put(Key(4), rnd.RandomString(100)));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(4),
                             Key(5)));
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForceOptimized;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  // All compacted to L6
  ASSERT_EQ("0,0,0,0,0,0,1", FilesPerLevel(0));
  db_->GetProperty(DB::Properties::kAggregatedTableProperties, &property);
  ParseTablePropertiesString(property, &output_tp);
  ASSERT_EQ(output_tp.num_range_deletions, 1);
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, MemtableMaxRangeDeletions) {
  // Tests option `memtable_max_range_deletions`.
  Options options = CurrentOptions();
  options.memtable_max_range_deletions = 50;
  options.level0_file_num_compaction_trigger = 5;
  DestroyAndReopen(options);

  for (int i = 0; i < 50; ++i) {
    // Intentionally delete overlapping ranges to see if the option
    // checks number of range tombstone fragments instead.
    ASSERT_OK(Put(Key(i), "val1"));
    ASSERT_OK(Put(Key(i + 1), "val2"));
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(i), Key(i + 2)));
    ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
    ASSERT_EQ(0, NumTableFilesAtLevel(0));
  }
  // One more write to trigger flush.
  ASSERT_OK(Put(Key(50), "val"));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(1, NumTableFilesAtLevel(0));

  // This should take effect for the next new memtable.
  ASSERT_OK(db_->SetOptions({{"memtable_max_range_deletions", "1"}}));
  ASSERT_OK(Flush());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             Key(50), Key(100)));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(2, NumTableFilesAtLevel(0));
  // One more write to trigger flush.
  ASSERT_OK(Put(Key(50), "new val"));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(3, NumTableFilesAtLevel(0));
}

TEST_F(DBRangeDelTest, FlushReasonStatsMemtableMaxRangeDeletions) {
  Options options = CurrentOptions();
  options.statistics = CreateDBStatistics();
  options.statistics->set_stats_level(StatsLevel::kAll);
  options.disable_auto_compactions = true;
  options.memtable_max_range_deletions = 1;

  auto flush_listener = std::make_shared<FlushCounterListener>();
  flush_listener->expected_flush_reason =
      FlushReason::kMemtableMaxRangeDeletions;
  options.listeners.push_back(flush_listener);

  DestroyAndReopen(options);

  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(10)));
  // The next write observes the pending flush request.
  ASSERT_OK(Put(Key(0), "value"));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  const uint64_t range_delete_flushes =
      TestGetTickerCount(options, FLUSH_REASON_MEMTABLE_MAX_RANGE_DELETIONS);
  ASSERT_GT(range_delete_flushes, 0);
  EXPECT_EQ(0, TestGetTickerCount(options, FLUSH_REASON_WRITE_BUFFER_FULL));
  EXPECT_EQ(0, TestGetTickerCount(options, FLUSH_REASON_WRITE_BUFFER_MANAGER));
  EXPECT_EQ(0, TestGetTickerCount(
                   options,
                   ATOMIC_FLUSH_REQUEST_REASON_MEMTABLE_MAX_RANGE_DELETIONS));
  EXPECT_EQ(0, TestGetTickerCount(options, ATOMIC_FLUSH_REQUEST_REASON_OTHER));
  EXPECT_EQ(range_delete_flushes,
            static_cast<uint64_t>(flush_listener->count.load()));
}

TEST_F(DBRangeDelTest, AtomicFlushReasonStatsMemtableMaxRangeDeletions) {
  Options options = CurrentOptions();
  options.statistics = CreateDBStatistics();
  options.statistics->set_stats_level(StatsLevel::kAll);
  options.atomic_flush = true;
  options.disable_auto_compactions = true;
  options.memtable_max_range_deletions = 1;

  auto flush_listener = std::make_shared<FlushCounterListener>();
  flush_listener->expected_flush_reason =
      FlushReason::kMemtableMaxRangeDeletions;
  options.listeners.push_back(flush_listener);

  CreateAndReopenWithCF({"pikachu"}, options);

  ASSERT_OK(Put(1, Key(0), "value"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(0),
                             Key(10)));
  // The next write observes the pending flush request.
  ASSERT_OK(Put(Key(0), "value"));
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_OK(dbfull()->TEST_WaitForBackgroundWork());

  const uint64_t range_delete_flushes =
      TestGetTickerCount(options, FLUSH_REASON_MEMTABLE_MAX_RANGE_DELETIONS);
  ASSERT_GE(range_delete_flushes, 2);
  EXPECT_EQ(1, TestGetTickerCount(
                   options,
                   ATOMIC_FLUSH_REQUEST_REASON_MEMTABLE_MAX_RANGE_DELETIONS));
  EXPECT_EQ(0, TestGetTickerCount(options, FLUSH_REASON_WRITE_BUFFER_FULL));
  EXPECT_EQ(0, TestGetTickerCount(
                   options, ATOMIC_FLUSH_REQUEST_REASON_WRITE_BUFFER_FULL));
  EXPECT_EQ(0, TestGetTickerCount(
                   options, ATOMIC_FLUSH_REQUEST_REASON_WRITE_BUFFER_MANAGER));
  EXPECT_EQ(0, TestGetTickerCount(options, ATOMIC_FLUSH_REQUEST_REASON_OTHER));
  EXPECT_EQ(range_delete_flushes,
            static_cast<uint64_t>(flush_listener->count.load()));
}

TEST_F(DBRangeDelTest, RangeDelReseekAfterFileReadError) {
  // This is to test a bug that is fixed in
  // https://github.com/meta/rocksdb/pull/11786.
  Options opts = CurrentOptions();
  opts.num_levels = 7;

  // Set up LSM
  //
  // L4: F1: [key1] F2: [key2]
  // L5:   F3:[DeleteRange(key3, key6)]
  // L6:               F4:[key3, key6]
  // Will inject error when reading from F2.
  // SeekToFirst() should land on key1.
  // Next() should encounter error when reading from F2,
  // and range del reseek should not reset this status.
  Random rnd(301);
  // L6
  ASSERT_OK(Put(Key(3), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(6), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);
  // L5
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(6)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);
  // L4
  ASSERT_OK(Put(Key(2), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(4);
  std::string fname;
  std::vector<LiveFileMetaData> live_files;
  db_->GetLiveFilesMetaData(&live_files);
  for (auto& meta : live_files) {
    if (meta.level == 4) {
      fname = meta.name;
      break;
    }
  }
  ASSERT_TRUE(!fname.empty());
  ASSERT_OK(Put(Key(1), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(4);

  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::Read::BeforeReturn", [&fname](void* pair_ptr) {
        auto p = static_cast<std::pair<std::string*, IOStatus*>*>(pair_ptr);
        if (p->first->find(fname) != std::string::npos) {
          *p->second = IOStatus::IOError();
          p->second->SetRetryable(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(iter->key(), Key(1));
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());
  iter.reset();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  SyncPoint::GetInstance()->DisableProcessing();

  // Reverse scan
  // LSM setup
  // L4: F1: [key2]  F2: [key7, key8]
  // L5:        F3:[[key3, key6)]
  // L6:        F4:[key1, key5]
  // Ingest error when read from F1.
  // SeekToLast() should land on key8.
  // During Prev(), MergingIterator will encounter error when reading from F1
  // and do a range del reseek (it sees key5 covered by a range tombstone).
  DestroyAndReopen(opts);
  // L6
  ASSERT_OK(Put(Key(1), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(5), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(6);
  // L5
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(6)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(5);
  // L4
  ASSERT_OK(Put(Key(2), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(4);
  live_files.clear();
  db_->GetLiveFilesMetaData(&live_files);
  for (auto& meta : live_files) {
    if (meta.level == 4) {
      fname = meta.name;
      break;
    }
  }
  ASSERT_TRUE(!fname.empty());
  ASSERT_OK(Put(Key(7), rnd.RandomString(100)));
  ASSERT_OK(Put(Key(8), rnd.RandomString(100)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(4);

  SyncPoint::GetInstance()->SetCallBack(
      "RandomAccessFileReader::Read::AnyOffset", [&fname](void* pair_ptr) {
        auto p = static_cast<std::pair<std::string*, IOStatus*>*>(pair_ptr);
        if (p->first->find(fname) != std::string::npos) {
          *p->second = IOStatus::IOError();
          p->second->SetRetryable(true);
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  iter.reset(db_->NewIterator(ReadOptions()));
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(iter->key(), Key(8));
  // Note that for reverse scan, DBIter will need to ensure
  // the key it returns is the one with the highest sequence number.
  // To return key7, it internally calls MergingIterator::Prev()
  // until it reaches a previous user key.
  iter->Prev();
  ASSERT_FALSE(iter->Valid());
  ASSERT_NOK(iter->status());
  ASSERT_TRUE(iter->status().IsIOError());

  iter.reset();
}

TEST_F(DBRangeDelTest, ReleaseSnapshotAfterIteratorCreation) {
  // Test that range tombstone code path in LevelIterator
  // does access ReadOptions::snapshot after Iterator creation.
  //
  // Put some data in L2 so that range tombstone in L1 will not be dropped.
  ASSERT_OK(Put(Key(0), "v"));
  ASSERT_OK(Put(Key(100), "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);

  // two L1 file with range del
  ASSERT_OK(Put(Key(1), "v"));
  ASSERT_OK(Put(Key(2), "v"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(4)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_OK(Put(Key(5), "v"));
  ASSERT_OK(Put(Key(6), "v"));
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(5),
                             Key(6)));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);

  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));

  const Snapshot* snapshot = db_->GetSnapshot();
  ReadOptions ro;
  ro.snapshot = snapshot;

  Iterator* iter = db_->NewIterator(ro);
  db_->ReleaseSnapshot(snapshot);

  iter->Seek(Key(1));
  std::vector<int> expected_keys{1, 2, 6, 100};
  for (int i : expected_keys) {
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), Key(i));
    iter->Next();
  }
  ASSERT_TRUE(!iter->Valid() && iter->status().ok());

  delete iter;
}

TEST_F(DBRangeDelTest, RefreshWithSnapshot) {
  ASSERT_OK(Put(Key(4), "4"));
  ASSERT_OK(Put(Key(6), "6"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), Key(3),
                             Key(5)));

  std::unique_ptr<Iterator> iter{db_->NewIterator(ReadOptions())};
  // Live Memtable
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(6));
  ASSERT_OK(iter->Refresh(snapshot));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(4));
  // Immutable Memtable
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(iter->Refresh(nullptr));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(6));
  ASSERT_OK(iter->Refresh(snapshot));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(4));
  // L0
  ASSERT_OK(Flush());
  ASSERT_EQ(1, NumTableFilesAtLevel(0));
  ASSERT_OK(iter->Refresh(nullptr));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(6));
  ASSERT_OK(iter->Refresh(snapshot));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(4));
  // L1
  MoveFilesToLevel(1);
  ASSERT_EQ(1, NumTableFilesAtLevel(1));
  ASSERT_OK(iter->Refresh(nullptr));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(6));
  ASSERT_OK(iter->Refresh(snapshot));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(4));
  // L1 with two file.
  // Test that when LevelIterator enters a new file,
  // it remembers which snapshot sequence number to use.
  ASSERT_OK(Put(Key(2), "2"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ(2, NumTableFilesAtLevel(1));
  ASSERT_OK(iter->Refresh(nullptr));
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  // LevelIterator is at the first file
  ASSERT_EQ(iter->key(), Key(2));
  ASSERT_OK(iter->Refresh(snapshot));
  // Will enter the second file, and create a new range tombstone iterator.
  // It should use the snapshot sequence number.
  iter->SeekToFirst();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), Key(4));
  iter.reset();
  db_->ReleaseSnapshot(snapshot);
}

TEST_F(DBRangeDelTest, RowCache) {
  Options options = CurrentOptions();
  options.row_cache = NewLRUCache(8 << 10);
  DestroyAndReopen(options);
  ASSERT_OK(Put(Key(3), "val"));
  ASSERT_TRUE(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               Key(3), Key(5))
                  .IsNotSupported());
  WriteBatch wb;
  ASSERT_OK(wb.Put(Key(6), "abc"));
  ASSERT_OK(wb.DeleteRange(Key(1), Key(5)));
  ASSERT_TRUE(db_->Write(WriteOptions(), &wb).IsNotSupported());
  ASSERT_EQ(Get(Key(3)), "val");
  // By default, memtable insertion failure will turn the DB to read-only mode.
  // The check for delete range should happen before that to fail early
  // and should not turn db into read-only mdoe.
  ASSERT_OK(Put(Key(5), "foo"));
}

TEST_F(DBRangeDelTest, SeekForPrevTest) {
  // open db
  Options options = GetDefaultOptions();
  options.create_if_missing = true;
  options.compaction_style = kCompactionStyleUniversal;

  // add SST partitioner, split sst file with prefix length 2
  options.sst_partitioner_factory = NewSstPartitionerFixedPrefixFactory(2);
  Reopen(options);

  // File uses SST partitioner, so it will be split into 3 files
  // SST file 1: ka1, ka2
  // SST file 2: kb1
  // SST file 3: kc1, kc2
  // Delete range covers from ka2 to kc2, which means record ka2 and kb1, kc1
  // are covered by the delete range

  std::vector<std::pair<std::string, std::string>> kv = {{"ka1", "value_1"},
                                                         {"ka2", "value_2"},
                                                         {"kb1", "value_3"},
                                                         {"kc1", "value_4"},
                                                         {"kc2", "value_5"}};
  for (auto& p : kv) {
    ASSERT_OK(Put(p.first, p.second));
  }

  ASSERT_OK(Flush());
  // Compact to Lmax, it should have seq 0 now.
  ASSERT_OK(CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Open an iterator and create a snapshot, so that keys are not deleted
  // completely by delete range in SST
  ReadOptions read_opts;
  read_opts.snapshot = db_->GetSnapshot();
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_opts));
  iter->SeekToFirst();
  // iterate all the keys and validate the value
  for (int i = 0; iter->Valid(); iter->Next()) {
    ASSERT_EQ(kv[i].first, iter->key().ToString());
    ASSERT_EQ(kv[i].second, iter->value().ToString());
    i++;
  }

  // use delete range to delete the record
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "ka2",
                             "kc2"));
  // Flush
  ASSERT_OK(Flush());
  // Compact to Lmax
  ASSERT_OK(CompactRange(CompactRangeOptions(), nullptr, nullptr));

  // Close the iterator and release the snapshot.
  ASSERT_OK(iter->status());
  iter.reset();
  db_->ReleaseSnapshot(read_opts.snapshot);

  // create second iterator, seek each key and validate result
  std::unique_ptr<Iterator> iter2(db_->NewIterator(ReadOptions()));
  // Validate keys are deleted
  iter2->SeekToFirst();
  ASSERT_TRUE(iter2->Valid());
  ASSERT_EQ("ka1", iter2->key().ToString());
  iter2->Next();
  ASSERT_TRUE(iter2->Valid());
  ASSERT_EQ("kc2", iter2->key().ToString());
  iter2->Next();
  ASSERT_FALSE(iter2->Valid());

  // Validate seek for prev result
  for (auto& p : kv) {
    iter2->SeekForPrev(p.first);
    ASSERT_TRUE(iter2->Valid());
    if (p.first == "kc2") {
      ASSERT_EQ("kc2", iter2->key().ToString());
    } else {
      ASSERT_EQ("ka1", iter2->key().ToString());
    }
  }
  ASSERT_OK(iter2->status());
  iter2.reset();
}

// A converted range tombstone must get a larger sequence number than every
// entry of an older sorted run, because MergingIterator relies on that. This
// test builds the case where a conversion right after a flush would get the
// same sequence number as an entry of an SST file, with point tombstones only:
// 1. Delete k35, k34 and then k33, the last one at sequence number S.
// 2. A scan with upper bound k35 sees the tombstones of k33 and k34 and
//    converts them into a range tombstone that starts at k33, at S.
// 3. A flush with no write after it, and a compaction into L1, move all of
//    these into one L1 file. At the same sequence number a range tombstone
//    sorts before a point key, so the smallest key of the L1 file becomes
//    (k33, S, kTypeRangeDeletion). The new memtable's earliest sequence number
//    is S.
// 4. A scan at S sees the tombstone of k33, because the range tombstone has
//    the same sequence number and does not cover it. So it sees a run of 3
//    tombstones, k33 to k35. A conversion of that run at S would start at the
//    same internal key as the L1 file, and a later reverse scan would leave a
//    stale range tombstone entry in MergingIterator's heap.
// The test checks that the scan at S does not convert, and that a scan after
// one more write does.
TEST_F(DBRangeDelTest, NoConversionAtFlushedPointTombstoneSequenceNumber) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.disable_auto_compactions = true;
  options.num_levels = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // L2 holds k30, k34 and k40. It keeps the compaction into L1 from dropping
  // the tombstones.
  ASSERT_OK(Put("k30", "v"));
  ASSERT_OK(Put("k34", "v"));
  ASSERT_OK(Put("k40", "v"));
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 2;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));

  ASSERT_OK(Delete("k35"));
  ASSERT_OK(Delete("k34"));
  ASSERT_OK(Delete("k33"));
  const SequenceNumber seq = db_->GetLatestSequenceNumber();
  {
    const Slice upper("k35");
    ReadOptions ro;
    ro.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->Seek("k31");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));

  ASSERT_OK(Flush());
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1, meta.levels[0].files.size());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                              {meta.levels[0].files[0].name}, 1));
  std::vector<std::vector<FileMetaData>> files;
  dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
  ASSERT_EQ(0, files[0].size());
  ASSERT_EQ(1, files[1].size());
  ParsedInternalKey smallest;
  ASSERT_OK(ParseInternalKey(files[1][0].smallest.Encode(), &smallest,
                             /*log_err_key=*/false));
  ASSERT_EQ("k33", smallest.user_key.ToString());
  ASSERT_EQ(seq, smallest.sequence);
  ASSERT_EQ(kTypeRangeDeletion, smallest.type);

  const std::vector<std::string> expected = {"k40", "k30"};
  auto reverse_scan = [&]() {
    std::vector<std::string> keys;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      keys.push_back(iter->key().ToString());
    }
    EXPECT_OK(iter->status());
    return keys;
  };
  ASSERT_EQ(seq, db_->GetLatestSequenceNumber());
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(expected, reverse_scan());

  // One more write raises the read sequence number above S, so the scan
  // converts the run, and the next scan reads through the new range
  // tombstone.
  ASSERT_OK(Delete("k1"));
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(2,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(expected, reverse_scan());
}

// A converted range tombstone must get a larger sequence number than every
// entry of an older sorted run, because MergingIterator relies on that. The
// test builds the case where a conversion right after an ingestion would get
// the same sequence number as the ingested entries:
// 1. One file is ingested at global sequence number G. It holds Delete of k61,
//    k62 and k63 and DeleteRange [k61, k65). The point tombstones are not
//    covered by the range tombstone, because they have the same sequence
//    number, so a scan sees a run of 3 visible tombstones.
// 2. The file overlaps an L0 file, so it lands in L0. A compaction moves both
//    files into one L1 file. At the same sequence number a range tombstone
//    sorts before a point key, so the smallest key of the L1 file becomes
//    (k61, G, kTypeRangeDeletion).
// 3. With no write after the ingestion, a reverse scan reads at G. A
//    conversion of [k61, k65) at G would have the same internal key as the
//    start of the L1 file. Then a later reverse scan that moves from that file
//    to the file before it, or past the start of L1, leaves a stale range
//    tombstone entry in MergingIterator's heap.
// In the second case, the memtable is switched after the ingestion with no
// write. The new memtable has no ingestion cutoff, and its earliest sequence
// number is G, so the scan at G must not convert there either.
// The test checks that the scan at G does not convert, and that a scan after
// one more write does.
TEST_F(DBRangeDelTest, NoConversionAtIngestedSequenceNumber) {
  for (const bool switch_memtable : {false, true}) {
    SCOPED_TRACE(switch_memtable ? "memtable switched" : "same memtable");
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = 2;
    options.disable_auto_compactions = true;
    options.num_levels = 4;
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);

    // L2 holds k60, k62 and k65. k62 keeps the compaction into L1 from dropping
    // the point tombstones of k61, k62 and k63 and the range tombstone.
    ASSERT_OK(Put("k60", "v"));
    ASSERT_OK(Put("k62", "v"));
    ASSERT_OK(Put("k65", "v"));
    CompactRangeOptions cro;
    cro.change_level = true;
    cro.target_level = 2;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
    // An L0 file that overlaps the ingested file.
    ASSERT_OK(Put("k64", "v"));
    ASSERT_OK(Flush());
    // A memtable key, so that the memtable is a child of MergingIterator. It
    // does not overlap the ingested file, so the ingestion does not flush.
    ASSERT_OK(Put("k3", "v"));

    const std::string file = dbname_ + "/ingest.sst";
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.DeleteRange("k61", "k65"));
    ASSERT_OK(writer.Delete("k61"));
    ASSERT_OK(writer.Delete("k62"));
    ASSERT_OK(writer.Delete("k63"));
    ASSERT_OK(writer.Finish());
    ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
    const SequenceNumber ingested_seq = db_->GetLatestSequenceNumber();

    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    ASSERT_EQ(2, meta.levels[0].files.size());
    std::vector<std::string> l0_files;
    for (const auto& f : meta.levels[0].files) {
      l0_files.push_back(f.name);
    }
    ASSERT_OK(db_->CompactFiles(CompactionOptions(), l0_files, 1));
    std::vector<std::vector<FileMetaData>> files;
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
    ASSERT_EQ(0, files[0].size());
    ASSERT_EQ(1, files[1].size());
    ParsedInternalKey smallest;
    ASSERT_OK(ParseInternalKey(files[1][0].smallest.Encode(), &smallest,
                               /*log_err_key=*/false));
    ASSERT_EQ("k61", smallest.user_key.ToString());
    ASSERT_EQ(ingested_seq, smallest.sequence);
    ASSERT_EQ(kTypeRangeDeletion, smallest.type);
    if (switch_memtable) {
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    }

    const std::vector<std::string> expected = {"k65", "k60", "k3"};
    auto reverse_scan = [&]() {
      std::vector<std::string> keys;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      EXPECT_OK(iter->status());
      return keys;
    };
    ASSERT_EQ(ingested_seq, db_->GetLatestSequenceNumber());
    ASSERT_EQ(expected, reverse_scan());
    ASSERT_EQ(0,
              TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
    ASSERT_EQ(expected, reverse_scan());

    // One more write raises the read sequence number above G, so the scan
    // converts the run, and the next scan reads through the new range
    // tombstone.
    ASSERT_OK(Delete("k1"));
    ASSERT_EQ(expected, reverse_scan());
    ASSERT_EQ(1,
              TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
    ASSERT_EQ(expected, reverse_scan());
  }
}

// A converted range tombstone must get a larger sequence number than every
// entry of an older sorted run (see the test
// NoConversionAtFlushedPointTombstoneSequenceNumber above).
// CreateColumnFamilyWithImport() creates the new column family with a memtable
// whose earliest sequence number is the DB's last sequence number L, and the
// import then raises the DB's last sequence number to the largest sequence
// number S of the imported files. In this test, a DB with the
// L1 file of NoConversionAtFlushedPointTombstoneSequenceNumber, whose smallest
// key is (k33, S, kTypeRangeDeletion), is exported and imported into a new DB,
// where L is below S. With no write after the import, a scan reads at S, which
// is above the memtable's earliest sequence number. A conversion of the run
// k33 to k35 at S would start at the same internal key as the imported L1 file,
// and a later reverse scan would leave a stale range tombstone entry in
// MergingIterator's heap. The test checks that the scan at S does not convert,
// and that a scan after one more write does.
TEST_F(DBRangeDelTest, NoConversionAtImportedSequenceNumber) {
  Options options = CurrentOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.disable_auto_compactions = true;
  options.num_levels = 4;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);

  // The same files as in NoConversionAtFlushedPointTombstoneSequenceNumber: L2
  // holds k30, k34 and k40, and L1 holds the tombstones of k33, k34 and k35
  // and the range tombstone that a scan converted at S.
  ASSERT_OK(Put("k30", "v"));
  ASSERT_OK(Put("k34", "v"));
  ASSERT_OK(Put("k40", "v"));
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 2;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(Delete("k35"));
  ASSERT_OK(Delete("k34"));
  ASSERT_OK(Delete("k33"));
  const SequenceNumber seq = db_->GetLatestSequenceNumber();
  {
    const Slice upper("k35");
    ReadOptions ro;
    ro.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->Seek("k31");
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_OK(Flush());
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1, meta.levels[0].files.size());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                              {meta.levels[0].files[0].name}, 1));

  // A new DB, whose last sequence number is below S.
  ColumnFamilyHandle* cfh = nullptr;
  ASSERT_NO_FATAL_FAILURE(ExportAndImportDefault(
      options,
      [&]() {
        options.statistics = CreateDBStatistics();
        DestroyAndReopen(options);
        ASSERT_LT(db_->GetLatestSequenceNumber(), seq);
      },
      &cfh));
  ASSERT_NO_FATAL_FAILURE(
      AssertLastL1FileStartsAtRangeTombstone(cfh, "k33", seq));
  ASSERT_EQ(seq, db_->GetLatestSequenceNumber());

  const std::vector<std::string> expected = {"k40", "k30"};
  auto reverse_scan = [&]() {
    std::vector<std::string> keys;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      keys.push_back(iter->key().ToString());
    }
    EXPECT_OK(iter->status());
    return keys;
  };
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(0,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(expected, reverse_scan());

  // One more write raises the read sequence number above S, so the scan
  // converts the run, and the next scan reads through the new range
  // tombstone.
  ASSERT_OK(db_->Delete(WriteOptions(), cfh, "k1"));
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(expected, reverse_scan());
}

// Below L0, a level iterator whose file runs out of point keys returns the
// file's largest key as a sentinel. The sentinel keeps the file's range
// tombstones in the merging iterator's heap, and when the merging iterator
// moves past it, the level moves on to the next file and the merging iterator
// adds that file's tombstones. A file with no range tombstones and no next file
// to move to needs neither.
class DBRangeDelSentinelTest : public DBRangeDelTest {
 protected:
  ~DBRangeDelSentinelTest() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }

  // Two L1 files without range tombstones, holding prefixes
  // {p000, p002, p004} and {p010, p012}.
  void OpenWithTwoFileLevel() {
    OpenWithTwoFileLevel(PrefixFilterOptions(CurrentOptions()),
                         /*tombstone_in_first_file=*/false);
  }

  // Same, optionally with the range tombstone [p001, p002) in the first file.
  void OpenWithTwoFileLevel(const Options& options,
                            bool tombstone_in_first_file) {
    DestroyAndReopen(options);
    if (tombstone_in_first_file) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "p001", "p002"));
    }
    for (const char* key : {"p000:a", "p002:a", "p004:a"}) {
      ASSERT_OK(Put(key, "v"));
    }
    ASSERT_OK(Flush());
    MoveFilesToLevel(1);
    for (const char* key : {"p010:a", "p012:a"}) {
      ASSERT_OK(Put(key, "v"));
    }
    ASSERT_OK(Flush());
    MoveFilesToLevel(1);
    ASSERT_EQ("0,2", FilesPerLevel());
  }

  void CountSentinels() {
    SyncPoint::GetInstance()->SetCallBack(
        "LevelIterator::TrySetDeleteRangeSentinel:Set",
        [this](void* /*arg*/) { sentinels_++; });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  std::atomic<int> sentinels_{0};
};

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenPrefixRunsOutInFile) {
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoFileLevel());
  CountSentinels();
  ReadOptions read_options;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  // p001 sorts into the first file, which has no key with that prefix, and the
  // second file starts with another prefix.
  iter->Seek("p001");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenLastFileRunsOut) {
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoFileLevel());
  CountSentinels();
  ReadOptions read_options;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p011");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenUpperBoundEndsBeforeNextFile) {
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoFileLevel());
  CountSentinels();
  Slice upper_bound("p005");
  ReadOptions read_options;
  read_options.total_order_seek = true;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p004");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p004:a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

// At the end of a file, the level iterator checks once whether the next file
// starts before iterate_upper_bound, whether or not it returns a sentinel for
// the file and whether the merging iterator moves past that sentinel in the
// same call or a later one.
TEST_F(DBRangeDelSentinelTest, UpperBoundCheckedOncePerFileEnd) {
  // Counts comparisons of the second file's smallest key, p010:a, with the
  // upper bounds below. Only the level iterator compares them in this order.
  class CountingComparator : public Comparator {
   public:
    const char* Name() const override { return "CountingComparator"; }
    int Compare(const Slice& a, const Slice& b) const override {
      if (a == "p010:a" && (b == "p005" || b == "p011")) {
        next_file_bound_checks++;
      }
      return BytewiseComparator()->Compare(a, b);
    }
    void FindShortestSeparator(std::string* start,
                               const Slice& limit) const override {
      BytewiseComparator()->FindShortestSeparator(start, limit);
    }
    void FindShortSuccessor(std::string* key) const override {
      BytewiseComparator()->FindShortSuccessor(key);
    }
    mutable std::atomic<int> next_file_bound_checks{0};
  } cmp;
  // The DB uses cmp, so close it before cmp goes away, also when an assertion
  // returns early.
  Defer close_db([this]() { Close(); });

  struct Case {
    bool tombstone_in_first_file;
    const char* upper_bound;
    // User keys from p004:a on, sentinels included.
    std::vector<std::string> expected_keys;
    int expected_sentinels;
  };
  const std::vector<Case> cases = {
      // The upper bound ends before the second file.
      {false, "p005", {"p004:a"}, 0},
      {true, "p005", {"p004:a", "p004:a"}, 1},
      // The second file starts before the upper bound.
      {false, "p011", {"p004:a", "p004:a", "p010:a"}, 1},
      {true, "p011", {"p004:a", "p004:a", "p010:a"}, 1},
  };
  CountSentinels();
  for (const Case& c : cases) {
    SCOPED_TRACE(
        "tombstone_in_first_file=" + std::to_string(c.tombstone_in_first_file) +
        " upper_bound=" + c.upper_bound);
    Options options = CurrentOptions();
    options.disable_auto_compactions = true;
    options.comparator = &cmp;
    ASSERT_NO_FATAL_FAILURE(
        OpenWithTwoFileLevel(options, c.tombstone_in_first_file));

    Slice upper_bound(c.upper_bound);
    ReadOptions read_options;
    read_options.total_order_seek = true;
    read_options.iterate_upper_bound = &upper_bound;
    ColumnFamilyData* cfd = static_cast_with_check<ColumnFamilyHandleImpl>(
                                db_->DefaultColumnFamily())
                                ->cfd();
    Arena arena;
    MergeIteratorBuilder merge_iter_builder(&cfd->internal_comparator(), &arena,
                                            /*prefix_seek_mode=*/false);
    InternalIterator* level_iter =
        cfd->GetSuperVersion()->current->TEST_GetLevelIterator(
            read_options, &merge_iter_builder, /*level=*/1,
            /*allow_unprepared_value=*/true);
    // Lets the level iterator track range tombstones.
    InternalIterator* merging_iter = merge_iter_builder.Finish();
    Defer destroy_iters(
        [merging_iter]() { merging_iter->~InternalIterator(); });

    IterKey target;
    target.SetInternalKey("p004", kMaxSequenceNumber, kValueTypeForSeek);
    level_iter->Seek(target.GetInternalKey());
    ASSERT_TRUE(level_iter->Valid());
    ASSERT_EQ(level_iter->user_key(), "p004:a");
    cmp.next_file_bound_checks = 0;
    sentinels_ = 0;
    level_iter->Next();
    for (size_t i = 1; i < c.expected_keys.size(); ++i) {
      ASSERT_TRUE(level_iter->Valid());
      ASSERT_EQ(level_iter->user_key(), c.expected_keys[i]);
      if (c.expected_keys[i] != "p010:a") {
        ASSERT_TRUE(level_iter->IsDeleteRangeSentinelKey());
        level_iter->Next();
      }
    }
    if (c.expected_keys.back() != "p010:a") {
      ASSERT_FALSE(level_iter->Valid());
    }
    ASSERT_OK(level_iter->status());
    EXPECT_EQ(c.expected_sentinels, sentinels_.load());
    EXPECT_EQ(1, cmp.next_file_bound_checks.load());
  }
}

TEST_F(DBRangeDelSentinelTest, TombstoneInFileOutlivesPrefixRunningOut) {
  DestroyAndReopen(PrefixFilterOptions(CurrentOptions()));
  ASSERT_OK(Put("p001:b", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  // The first L1 file deletes p001:b but holds no p001 key itself, so a p001
  // seek runs out of keys in it while its tombstone still has to apply.
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "p001",
                             "p002"));
  ASSERT_OK(Put("p000:a", "v"));
  ASSERT_OK(Put("p002:a", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_OK(Put("p010:a", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,2,1", FilesPerLevel());

  ReadOptions read_options;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p001");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBRangeDelSentinelTest, TombstoneInNextFileAppliesAfterNext) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  DestroyAndReopen(options);
  ASSERT_OK(Put("b5", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  // The first L1 file has no tombstones. The second one deletes b5, so the
  // merging iterator must pick up its tombstone when Next() moves the level
  // onto it.
  ASSERT_OK(Put("a1", "v"));
  ASSERT_OK(Put("a2", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b0", "b9"));
  ASSERT_OK(Put("c1", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,2,1", FilesPerLevel());

  ASSERT_EQ(std::vector<std::string>({"a1", "a2", "c1"}),
            ScanAllKeys(db_.get(), ReadOptions(), /*forward=*/true));
}

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenSingleFileLevelRunsOut) {
  DestroyAndReopen(PrefixFilterOptions(CurrentOptions()));
  for (const char* key : {"p000:a", "p002:a", "p004:a"}) {
    ASSERT_OK(Put(key, "v"));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,1", FilesPerLevel());
  CountSentinels();
  ReadOptions read_options;
  read_options.prefix_same_as_start = true;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p001");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenMidFileReachesUpperBound) {
  ASSERT_NO_FATAL_FAILURE(OpenWithTwoFileLevel());
  CountSentinels();
  Slice upper_bound("p003");
  ReadOptions read_options;
  read_options.total_order_seek = true;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p002");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p002:a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

TEST_F(DBRangeDelSentinelTest, TombstoneInFileOutlivesMidFileUpperBound) {
  DestroyAndReopen(PrefixFilterOptions(CurrentOptions()));
  ASSERT_OK(Put("p001:b", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  // L1 file 0 holds [p001, p002) and p004:a, so seeking p001 with upper bound
  // p003 stops mid-file on kOutOfBound while the tombstone must still cover
  // p001:b in L2.
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "p001",
                             "p002"));
  ASSERT_OK(Put("p000:a", "v"));
  ASSERT_OK(Put("p004:a", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_OK(Put("p010:a", "v"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,2,1", FilesPerLevel());

  Slice upper_bound("p003");
  ReadOptions read_options;
  read_options.total_order_seek = true;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Seek("p001");
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
}

TEST_F(DBRangeDelSentinelTest, NoSentinelWhenMultiScanRangeEndsInFile) {
  Options options = CurrentOptions();
  options.disable_auto_compactions = true;
  BlockBasedTableOptions table_options;
  // Put each key in its own data block so MultiScan has distinct block ranges
  // within each file.
  table_options.block_size = 1;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  for (const char* key : {"p000:a", "p002:a", "p004:a"}) {
    ASSERT_OK(Put(key, std::string(64, 'v')));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  for (const char* key : {"p010:a", "p012:a", "p014:a"}) {
    ASSERT_OK(Put(key, std::string(64, 'v')));
  }
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_EQ("0,2", FilesPerLevel());

  CountSentinels();
  std::atomic<int> dropped{0};
  SyncPoint::GetInstance()->SetCallBack(
      "LevelIterator::SetFileIterator:DeleteIterator", [&](void* old_iter) {
        if (old_iter != nullptr) {
          dropped++;
        }
      });

  MultiScanArgs scan_opts(BytewiseComparator());
  scan_opts.insert(Slice("p000"), Slice("p001"));
  scan_opts.insert(Slice("p004"), Slice("p005"));
  scan_opts.insert(Slice("p010"), Slice("p011"));
  scan_opts.insert(Slice("p014"), Slice("p015"));
  Slice upper_bound("p001");
  ReadOptions read_options;
  read_options.total_order_seek = true;
  read_options.iterate_upper_bound = &upper_bound;
  std::unique_ptr<Iterator> iter(db_->NewIterator(read_options));
  iter->Prepare(scan_opts);
  ASSERT_OK(iter->status());

  // First range in file 0 ends mid-file with kOutOfBound: no sentinel is
  // emitted and file 0's prepared iterator stays for the second range.
  iter->Seek("p000");
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p000:a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
  ASSERT_EQ(0, dropped.load());

  // Second (last) range in file 0.
  upper_bound = "p005";
  iter->Seek("p004");
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p004:a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);

  // First range in file 1 (last file) ends mid-file with kOutOfBound:
  // file 1's prepared iterator must stay alive for the second range.
  upper_bound = "p011";
  iter->Seek("p010");
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p010:a", iter->key());
  const int drops_in_last_file = dropped.load();
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
  ASSERT_EQ(drops_in_last_file, dropped.load());

  upper_bound = "p015";
  iter->Seek("p014");
  ASSERT_OK(iter->status());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("p014:a", iter->key());
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(0, sentinels_);
}

namespace {
// Head mark tests (see MemTableHeadMark in db/memtable.h). The queue keys are
// "q0000", "q0001", ... A consumer scan starts with Seek("q").
std::string QKey(int i) {
  char buf[16];
  snprintf(buf, sizeof(buf), "q%04d", i);
  return buf;
}

// A mark of the active memtable, with copies of its keys.
struct HeadMarkView {
  std::string start;
  std::string end;
  std::string usable_end;
  bool lowered = false;
  bool start_exclusive = false;
  bool operator==(const HeadMarkView& o) const {
    return start == o.start && end == o.end && usable_end == o.usable_end &&
           lowered == o.lowered && start_exclusive == o.start_exclusive;
  }
};

std::ostream& operator<<(std::ostream& os, const HeadMarkView& m) {
  return os << "[" << m.start << ", " << m.end
            << ") usable_end=" << m.usable_end << (m.lowered ? " lowered" : "")
            << (m.start_exclusive ? " start_exclusive" : "");
}

// Counts the seeks that a mark moved and records every publish result.
class HeadMarkTracker {
 public:
  HeadMarkTracker() {
    SyncPoint::GetInstance()->SetCallBack("MergingIterator::SeekOverHeadMark",
                                          [this](void*) { ++uses; });
    SyncPoint::GetInstance()->SetCallBack(
        "MergingIterator::SeekForPrevOverHeadMark",
        [this](void*) { ++reverse_uses; });
    SyncPoint::GetInstance()->SetCallBack(
        "DBIter::MaybePublishHeadMark:Result", [this](void* arg) {
          results.push_back(*static_cast<HeadMarkPublishResult*>(arg));
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBIter::SeekInnerIterWithHeadMarks:ExtendClaim",
        [this](void*) { ++claim_extensions; });
    SyncPoint::GetInstance()->EnableProcessing();
  }
  ~HeadMarkTracker() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
  void Reset() {
    uses = 0;
    reverse_uses = 0;
    claim_extensions = 0;
    results.clear();
  }
  int uses = 0;
  int reverse_uses = 0;
  // Reverse seeks moved last by an immutable memtable's mark that extend a
  // claim of the active memtable (see DBIter::SeekInnerIterWithHeadMarks()).
  int claim_extensions = 0;
  std::vector<HeadMarkPublishResult> results;
};

// Makes a mark wrong with the known compaction filter limitation (see the
// Limits paragraph of MemTableHeadMark): when enabled, a compaction that
// reads "p" drops every entry up to q0016, also the delete of q0015.
class HeadMarkSkipFilter : public CompactionFilter {
 public:
  Decision FilterV2(int /*level*/, const Slice& key, ValueType /*type*/,
                    const Slice& /*existing_value*/, std::string* /*new_value*/,
                    std::string* skip_until) const override {
    if (enabled && key == "p") {
      *skip_until = QKey(16);
      return Decision::kRemoveAndSkipUntil;
    }
    return Decision::kKeep;
  }
  const char* Name() const override { return "HeadMarkSkipFilter"; }
  // MoveFilesToLevel() also compacts, so the filter skips only when the test
  // enables it.
  std::atomic<bool> enabled{false};
};
}  // namespace

class DBHeadMarkTest : public DBRangeDelTest {
 public:
  Options HeadMarkOptions() {
    Options options = CurrentOptions();
    // A run of 4 tombstones is enough for a mark, so short tests make marks.
    options.min_tombstones_for_range_conversion = 4;
    options.range_conversion_head_marks = true;
    options.disable_auto_compactions = true;
    options.write_buffer_size = 64 << 20;
    return options;
  }

  // Puts "q0000" .. "q<n-1>", then deletes the first `deleted` of them.
  void MakeQueue(int n, int deleted) {
    for (int i = 0; i < n; ++i) {
      ASSERT_OK(Put(QKey(i), "v"));
    }
    for (int i = 0; i < deleted; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
  }

  bool ActiveMemHeadMarksEnabled() {
    return static_cast_with_check<ColumnFamilyHandleImpl>(
               db_->DefaultColumnFamily())
        ->cfd()
        ->mem()
        ->HeadMarksEnabled();
  }

  std::vector<HeadMarkView> ActiveMarks(
      HeadMarkDirection dir = HeadMarkDirection::kForward) {
    auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
        db_->DefaultColumnFamily());
    std::vector<HeadMarkView> views;
    for (const MemTableHeadMark& m :
         cfh->cfd()->mem()->MemTable::TEST_HeadMarks(dir)) {
      views.push_back({m.start.ToString(), m.end.ToString(),
                       m.usable_end.ToString(), m.lowered, m.start_exclusive});
    }
    return views;
  }

  // The head mark bytes of the active memtable, and their budget.
  std::pair<size_t, size_t> HeadMarkBytesAndBudget() {
    const MemTable* mem = static_cast_with_check<ColumnFamilyHandleImpl>(
                              db_->DefaultColumnFamily())
                              ->cfd()
                              ->mem();
    return {mem->TEST_HeadMarkBytes(), mem->TEST_HeadMarkByteBudget()};
  }

  // The bytes of the lowered marks of the active memtable, and their cap
  // (MemTable::HeadMarkLoweringBudget()).
  std::pair<size_t, size_t> HeadMarkLoweringBytesAndBudget() {
    MemTable* mem = static_cast_with_check<ColumnFamilyHandleImpl>(
                        db_->DefaultColumnFamily())
                        ->cfd()
                        ->mem();
    return {mem->TEST_HeadMarkLoweringBytes(),
            mem->TEST_HeadMarkLoweringBudget()};
  }

  // Returns an iterator of the default column family that keeps the Version
  // from before an ingestion but reads at the ingested file's sequence number
  // S. The ingested file deletes `deleted`, which must overlap an SST file and
  // no memtable key, so the file gets a new sequence number and the memtable
  // is not flushed. An iterator that references its Version before it reads
  // the sequence number gets the current Version instead (see
  // DBImpl::SuperVersionMissesIngestion()). Only an in-place
  // Iterator::Refresh() can still pair the two: one IngestExternalFiles()
  // call into the column families "other" (handles_[0]) and default pauses
  // after it has published S and installed the first column family, while
  // the iterator refreshes in place. Requires CreateColumnFamilies({"other"}).
  // Do not scan before calling it: a converted range tombstone in the default
  // memtable makes Refresh() rebuild the tree, which waits for the DB mutex
  // that the paused ingestion holds, so the test would hang. Returns nullptr
  // after a test failure, for example if the ingestion fails before it
  // pauses; every wait is bounded, so the test fails instead of hanging. It
  // turns sync point processing off at the end, so create a HeadMarkTracker
  // after calling it.
  std::unique_ptr<Iterator> IteratorWithOldVersionAtNewSeq(
      const Options& options, const std::string& deleted) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    const std::string other_file = dbname_ + "/other.sst";
    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      EXPECT_OK(writer.Open(other_file));
      EXPECT_OK(writer.Put("x", "v"));
      EXPECT_OK(writer.Finish());
    }
    {
      SstFileWriter writer(EnvOptions(), options);
      EXPECT_OK(writer.Open(file));
      EXPECT_OK(writer.Delete(deleted));
      EXPECT_OK(writer.Finish());
    }
    // `paused` gets true when the ingestion pauses, or false if the ingestion
    // returns without pausing. `once` makes sure only one of them sets it.
    std::atomic<bool> once{false};
    std::promise<bool> paused;
    std::promise<void> refreshed;
    std::shared_future<void> refreshed_future = refreshed.get_future().share();
    constexpr char kPause[] =
        "DBImpl::IngestExternalFiles:InstallSVForFirstCF:0";
    SyncPoint::GetInstance()->SetCallBack(kPause, [&](void*) {
      if (!once.exchange(true)) {
        paused.set_value(true);
        refreshed_future.wait_for(std::chrono::minutes(5));
      }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    port::Thread ingester([&]() {
      IngestExternalFileArg other_arg;
      other_arg.column_family = handles_[0];
      other_arg.external_files = {other_file};
      IngestExternalFileArg arg;
      arg.column_family = db_->DefaultColumnFamily();
      arg.external_files = {file};
      EXPECT_OK(db_->IngestExternalFiles({other_arg, arg}));
      if (!once.exchange(true)) {
        paused.set_value(false);
      }
    });
    // This Defer releases and joins the ingester, even after a failure.
    bool released = false;
    Defer cleanup([&]() {
      if (!released) {
        refreshed.set_value();
      }
      ingester.join();
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearCallBack(kPause);
    });
    std::future<bool> paused_future = paused.get_future();
    if (paused_future.wait_for(std::chrono::minutes(5)) !=
            std::future_status::ready ||
        !paused_future.get()) {
      ADD_FAILURE() << "The ingestion did not pause";
      return nullptr;
    }
    // The ingestion holds the DB mutex here. The default column family still
    // has its old SuperVersion, so the refresh keeps the iterator tree and
    // takes the new sequence number without the mutex.
    EXPECT_OK(iter->Refresh());
    released = true;
    refreshed.set_value();
    return iter;
  }

  // Writes the layout of the DeleteFilesInRange() tests. An L2 file holds
  // "q0", and an L1 file holds the range tombstone ["q", "q1"), which hides
  // it. "a" and "z" keep the L2 file out of the range that DeleteL1File()
  // deletes. The memtable holds the queue of MakeQueue(11, 10). "q0" sorts
  // before "q0000", so the converted range tombstone, which starts at the
  // first point tombstone q0000, does not cover it, but a mark, which starts
  // at the seek key "q", does.
  void MakeKeyHiddenByL1File() {
    ASSERT_OK(Put("a", "va"));
    ASSERT_OK(Put("q0", "old"));
    ASSERT_OK(Put("z", "vz"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(2);
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "q",
                               "q1"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(1);
    MakeQueue(/*n=*/11, /*deleted=*/10);
  }

  // Deletes the L1 file of MakeKeyHiddenByL1File(), which makes "q0" visible.
  void DeleteL1File() {
    const Slice begin("q");
    const Slice end("q1");
    ASSERT_OK(DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin,
                                 &end));
    ASSERT_EQ(1, NumTableFilesAtLevel(2));
    ASSERT_EQ(0, NumTableFilesAtLevel(1));
  }

  // The options of MakeWrongMark(). They keep the first memtable in memory
  // after one memtable switch.
  Options WrongMarkOptions(HeadMarkSkipFilter* filter) {
    Options options = HeadMarkOptions();
    options.compaction_filter = filter;
    options.max_write_buffer_number = 4;
    options.min_write_buffer_number_to_merge = 2;
    return options;
  }

  // Makes the active memtable's mark ["q", q0020) wrong: it skips q0015, but
  // Get(q0015) returns "old". L2 holds q0015 = "old". The scans see a
  // delete of q0015 in L0 and publish and extend the mark over it, and then
  // `filter` drops that delete in a compaction into L1. The memtable keeps
  // the live keys q0020 to q0023. The DB must be open with
  // WrongMarkOptions(filter).
  void MakeWrongMark(HeadMarkSkipFilter* filter) {
    ASSERT_OK(Put(QKey(15), "old"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(2);
    // An L0 file deletes q0015. Its "p" makes the filter skip that delete.
    ASSERT_OK(Put("p", "x"));
    ASSERT_OK(Delete(QKey(15)));
    ASSERT_OK(Flush());
    for (int i : {0, 1, 2, 3, 4, 5, 6, 20, 21, 22, 23}) {
      ASSERT_OK(Put(QKey(i), "v"));
    }
    for (int i = 0; i <= 5; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    ASSERT_EQ(QKey(6), SeekFirst("q"));
    // A late put lowers the mark. The next scan, sent by the lowered mark,
    // sees a run of 3 deletes (q0005, q0006 and the L0 delete of q0015),
    // which is below the threshold of 4. It extends the mark to q0020 and
    // converts nothing, so no range tombstone covers q0015.
    ASSERT_OK(Put(QKey(5), "late"));
    ASSERT_OK(Delete(QKey(5)));
    ASSERT_OK(Delete(QKey(6)));
    ASSERT_EQ(QKey(20), SeekFirst("q"));
    ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(20), QKey(20), false}}),
              ActiveMarks());

    // The filter drops the delete of q0015, so Get() returns the old value
    // again, but the mark still skips q0015.
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    ASSERT_EQ(1, meta.levels[0].files.size());
    filter->enabled = true;
    ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                                {meta.levels[0].files[0].name}, 1));
    filter->enabled = false;
    ASSERT_EQ("old", Get(QKey(15)));
    ASSERT_EQ(QKey(20), SeekFirst("q"));
  }

  // Returns the last key at or before `target`, or "" if there is none.
  std::string SeekForPrevLast(const std::string& target,
                              const ReadOptions& ro = ReadOptions()) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekForPrev(target);
    EXPECT_OK(iter->status());
    return iter->Valid() ? iter->key().ToString() : "";
  }

  // Returns the last key below `upper_bound` with SeekToLast(), or "".
  std::string SeekToLastBelow(const std::string& upper_bound) {
    const Slice ub(upper_bound);
    ReadOptions ro;
    ro.iterate_upper_bound = &ub;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekToLast();
    EXPECT_OK(iter->status());
    return iter->Valid() ? iter->key().ToString() : "";
  }

  // Returns the first key at or after `target`, or "" if there is none.
  std::string SeekFirst(const std::string& target,
                        const ReadOptions& ro = ReadOptions()) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->Seek(target);
    EXPECT_OK(iter->status());
    return iter->Valid() ? iter->key().ToString() : "";
  }
};

TEST_F(DBHeadMarkTest, ScanPublishesMarkAndNextScanUsesIt) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  HeadMarkTracker tracker;

  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  ASSERT_EQ(0, tracker.uses);
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));

  // The next scan seeks over the dead prefix with the mark and finds no run
  // to publish.
  tracker.Reset();
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
  ASSERT_TRUE(tracker.results.empty());
  // A seek key inside the mark uses it too.
  ASSERT_EQ(QKey(10), SeekFirst(QKey(3)));
  ASSERT_EQ(2, tracker.uses);
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
  ASSERT_EQ(2, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));
}

// With range_conversion_head_marks false, scans make and use no head marks,
// but the conversion still inserts its range tombstone.
TEST_F(DBHeadMarkTest, HeadMarksOffKeepsConversion) {
  Options options = HeadMarkOptions();
  options.range_conversion_head_marks = false;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  HeadMarkTracker tracker;

  ASSERT_FALSE(ActiveMemHeadMarksEnabled());
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_TRUE(tracker.results.empty());
  ASSERT_EQ(0, tracker.uses);
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ(1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));
}

// SetOptions() on range_conversion_head_marks applies at once to new
// iterators, and to memtables only from the next memtable switch.
TEST_F(DBHeadMarkTest, SetOptionsTurnsHeadMarksOffAndOn) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/30, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));
  HeadMarkTracker tracker;

  ASSERT_OK(db_->SetOptions({{"range_conversion_head_marks", "false"}}));
  // The active memtable keeps its marks, and writers still check them.
  ASSERT_TRUE(ActiveMemHeadMarksEnabled());
  // A new iterator neither uses the mark nor publishes one, but it still
  // converts the new run q0010 .. q0015.
  for (int i = 10; i < 16; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const uint64_t inserted =
      TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED);
  ASSERT_EQ(QKey(16), SeekFirst("q"));
  ASSERT_EQ(0, tracker.uses);
  ASSERT_TRUE(tracker.results.empty());
  ASSERT_EQ(inserted + 1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  // An iterator from before the change still uses the mark.
  old_iter->Seek("q");
  ASSERT_OK(old_iter->status());
  ASSERT_TRUE(old_iter->Valid());
  ASSERT_EQ(QKey(10), old_iter->key());
  ASSERT_EQ(1, tracker.uses);
  old_iter.reset();

  // The next memtable keeps no marks.
  ASSERT_OK(Flush());
  ASSERT_FALSE(ActiveMemHeadMarksEnabled());

  // After a change back to true, the current memtable still keeps no marks.
  // The memtable after the next switch keeps them, and a scan publishes a
  // mark into it.
  ASSERT_OK(db_->SetOptions({{"range_conversion_head_marks", "true"}}));
  ASSERT_FALSE(ActiveMemHeadMarksEnabled());
  // Flush() switches only a memtable that has entries.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  ASSERT_TRUE(ActiveMemHeadMarksEnabled());
  for (int i = 16; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  tracker.Reset();
  ASSERT_EQ(QKey(20), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(20), QKey(20), false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, RunInTheMiddleOfAScanMakesNoMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/0);
  for (int i = 1; i < 11; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek("q");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(0), iter->key());
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(11), iter->key());
  ASSERT_OK(iter->status());
  ASSERT_TRUE(tracker.results.empty());
  ASSERT_TRUE(ActiveMarks().empty());
}

TEST_F(DBHeadMarkTest, SeveralQueuesGetSeparateMarks) {
  DestroyAndReopen(HeadMarkOptions());
  for (const char* q : {"a", "b"}) {
    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(Put(q + std::to_string(i), "v"));
    }
    for (int i = 0; i < 6; ++i) {
      ASSERT_OK(Delete(q + std::to_string(i)));
    }
  }
  ASSERT_EQ("a6", SeekFirst("a"));
  ASSERT_EQ("b6", SeekFirst("b"));
  ASSERT_EQ(std::vector<HeadMarkView>(
                {{"a", "a6", "a6", false}, {"b", "b6", "b6", false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, ScanSentByMarkExtendsIt) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/30, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  HeadMarkTracker tracker;

  // Two more deletions are too few for an extension.
  ASSERT_OK(Delete(QKey(10)));
  ASSERT_OK(Delete(QKey(11)));
  ASSERT_EQ(QKey(12), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kRefusedShort},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  // A short run is not counted as refused.
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));

  // Four tombstones after the mark are enough.
  tracker.Reset();
  ASSERT_OK(Delete(QKey(12)));
  ASSERT_OK(Delete(QKey(13)));
  ASSERT_EQ(QKey(14), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(14), QKey(14), false}}),
            ActiveMarks());
  // The extension is counted as a publish.
  ASSERT_EQ(2, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
}

TEST_F(DBHeadMarkTest, LatePutLowersMarkAndDeleteRepairsIt) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));

  // A late item inside the dead prefix lowers the mark, so scans find it.
  ASSERT_OK(Put(QKey(5), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), true}}),
            ActiveMarks());
  ASSERT_EQ(QKey(5), SeekFirst("q"));
  // A deletion inside the mark does not change it.
  ASSERT_OK(Delete(QKey(3)));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), true}}),
            ActiveMarks());

  // After the consumer deletes the late item, the next scan sees one
  // tombstone, and the rest of the old prefix is covered by the converted
  // range tombstone. One tombstone is enough to extend a lowered mark.
  HeadMarkTracker tracker;
  ASSERT_OK(Delete(QKey(5)));
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, PutEntityAndMergeLowerMark) {
  // Every live entry type lowers a mark that holds its key, not only a Put.
  // Here a PutEntity and a Merge (with no base value) each revive a key in
  // the dead prefix.
  Options options = HeadMarkOptions();
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  ASSERT_OK(db_->PutEntity(WriteOptions(), db_->DefaultColumnFamily(), QKey(7),
                           WideColumns{{"c", "v"}}));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(7), QKey(7), true}}),
            ActiveMarks());
  ASSERT_EQ(QKey(7), SeekFirst("q"));

  ASSERT_OK(Merge(QKey(5), "m"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), true}}),
            ActiveMarks());
  ASSERT_EQ(QKey(5), SeekFirst("q"));
  ASSERT_EQ("m", Get(QKey(5)));
}

TEST_F(DBHeadMarkTest, WriterDuringValidationKeepsItsLoweredMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  // A late put lands after the claim is stored and before the validation
  // walk. The writer must see the claim and lower it.
  bool put_done = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::PublishHeadMark:BeforeValidate", [&](void*) {
        if (!put_done) {
          put_done = true;
          ASSERT_OK(Put(QKey(5), "late"));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(put_done);
  // The scan did not raise usable_end over the writer's mark.
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), "q", true}}),
            ActiveMarks());
  ASSERT_EQ(QKey(5), SeekFirst("q"));

  // The claim moves no seek, so no scan can extend it, and its publisher gave
  // up. It must not block a new claim over its range. The consumer deletes
  // the late item and 4 more, and the next scan counts 5 tombstones ("q0000"
  // to "q0009" are under the converted range tombstone) and publishes a new
  // mark that seeks use.
  ASSERT_OK(Delete(QKey(5)));
  for (int i = 10; i < 14; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(14), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(14), QKey(14), false}}),
            ActiveMarks());
  tracker.Reset();
  ASSERT_EQ(QKey(14), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, ValidationStopsAtNewerLiveEntry) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  // The scan reads at a snapshot. A put inside the run after the snapshot is
  // invisible to the scan, so the scan claims it, and the walk must stop at
  // it.
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(5), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(10), SeekFirst("q", ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(5), false}}),
            ActiveMarks());
  ASSERT_EQ(QKey(5), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, RepeatedSeekWithoutProgressAllocatesNothing) {
  DestroyAndReopen(HeadMarkOptions());
  // An SST, so that every scan builds the merging iterator.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(5), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  // One iterator for all seeks. It keeps the range tombstones of the moment it
  // was created (none), so each seek counts the same deletions again.
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  iter->Seek("q");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(10), iter->key());
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(5), false}}),
            ActiveMarks());

  // Each seek uses the mark, runs to "q0010" and asks to extend it. The claim
  // already reaches "q0010", and the walk stops at "q0005" again, so nothing
  // changes and the memtable allocates nothing.
  auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
      db_->DefaultColumnFamily());
  const size_t mem_before = cfh->cfd()->mem()->ApproximateMemoryUsage();
  HeadMarkTracker tracker;
  for (int i = 0; i < 100; ++i) {
    iter->Seek("q");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(10), iter->key());
  }
  ASSERT_EQ(100, tracker.uses);
  ASSERT_EQ(mem_before, cfh->cfd()->mem()->ApproximateMemoryUsage());
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(5), false}}),
            ActiveMarks());
  ASSERT_OK(iter->status());
  iter.reset();
  db_->ReleaseSnapshot(snap);
  // A newer reader sees the put.
  ASSERT_EQ(QKey(5), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, ExtensionPassesAbandonedClaim) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/100, /*deleted=*/30);
  ASSERT_EQ(QKey(30), SeekFirst("q"));
  // A reader at an old snapshot claims [q0030, q0036), but its walk stops at
  // a newer put of q0030, so it abandons the claim.
  for (int i = 30; i < 36; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(30), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(36), SeekFirst(QKey(30), ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(30), QKey(30), false},
                                       {QKey(30), QKey(36), QKey(30), false}}),
            ActiveMarks());

  // The consumer deletes q0030 again and q0036 to q0089. The scan sent by
  // the mark at the queue start extends it over the abandoned claim, which
  // it drops.
  ASSERT_OK(Delete(QKey(30)));
  for (int i = 36; i < 90; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(90), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(90), QKey(90), false}}),
            ActiveMarks());
  tracker.Reset();
  ASSERT_EQ(QKey(90), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, RepeatedSeekWithoutProgressCountsOnce) {
  // READ_PATH_HEAD_MARKS_PUBLISHED counts only publishes that make more keys
  // usable. Here an iterator at an old snapshot repeats the same seek. Its run
  // ends inside its own mark, and its walk stops at the same newer put each
  // time, so only the first seek counts.
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  // An SST, so that every scan builds the merging iterator.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(5), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  HeadMarkTracker tracker;
  // The first seek claims [q0000, q0010). Its walk at the snapshot stops at
  // the newer put of q0005, so the mark is usable up to q0005.
  iter->Seek(QKey(0));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(10), iter->key());
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  const std::vector<HeadMarkView> marks = ActiveMarks();
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(0), QKey(10), QKey(5), false}}),
            marks);
  // Each later seek uses the mark, steps over q0005 to q0009, and tries to
  // extend the mark to q0010. The walk stops at q0005 again.
  for (int i = 0; i < 100; ++i) {
    iter->Seek(QKey(0));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(10), iter->key());
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(101, tracker.results.size());
  ASSERT_EQ(HeadMarkPublishResult::kNoProgress, tracker.results.back());
  ASSERT_EQ(marks, ActiveMarks());
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
  iter.reset();
  db_->ReleaseSnapshot(snap);
}

TEST_F(DBHeadMarkTest, RepeatedOldSnapshotSeekAddsOneAbandonedClaim) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  // An SST, so that every scan builds the merging iterator.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(1), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  // One iterator for all seeks. It keeps the range tombstones of the moment
  // it was created (none), so each seek counts the same deletions again. The
  // first seek claims [q0001, q0010), but its walk stops at the newer put of
  // q0001 at once, so nothing becomes usable and it abandons the claim. Each
  // later seek at the same snapshot would make the same claim, so it is
  // refused and allocates nothing. No seek made a key usable, so none counts
  // as published.
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  HeadMarkTracker tracker;
  iter->Seek(QKey(1));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(10), iter->key());
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kNoProgress},
      tracker.results);
  const size_t bytes = HeadMarkBytesAndBudget().first;
  for (int i = 0; i < 100; ++i) {
    iter->Seek(QKey(1));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(10), iter->key());
  }
  ASSERT_OK(iter->status());
  ASSERT_EQ(101, tracker.results.size());
  ASSERT_EQ(HeadMarkPublishResult::kRefusedOverlap, tracker.results.back());
  ASSERT_EQ(bytes, HeadMarkBytesAndBudget().first);
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(1), QKey(10), QKey(1), false}}),
            ActiveMarks());
  iter.reset();
  db_->ReleaseSnapshot(snap);

  // A newer reader sees the put. The consumer deletes it and q0010 to
  // q0013. The old reader converted q0002 to q0009, so the next scan counts
  // 5 tombstones. It is newer than the abandoned claim, so it replaces it.
  ASSERT_EQ(QKey(1), SeekFirst(QKey(1)));
  ASSERT_OK(Delete(QKey(1)));
  for (int i = 10; i < 14; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  tracker.Reset();
  ASSERT_EQ(QKey(14), SeekFirst(QKey(1)));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(1), QKey(14), QKey(14), false}}),
            ActiveMarks());
}

// Two readers at the same old snapshot seek two queues. Each queue has a newer
// put at its head, so each reader's claim is abandoned at once. Neither claim
// may drop the other: then each repeated seek finds its own abandoned claim
// and is refused, and the mark bytes stop growing. A newer scan of a third
// queue drops both abandoned claims and publishes a mark.
TEST_F(DBHeadMarkTest, TwoOldSnapshotReadersKeepTheirAbandonedClaims) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  // An SST, so that every scan builds the merging iterator.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  // Queue 1 is q0000 to q0019 and queue 2 is q0100 to q0119. The first 10
  // keys of each are deleted.
  MakeQueue(/*n=*/20, /*deleted=*/10);
  for (int i = 100; i < 120; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 100; i < 110; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(1), "late"));
  ASSERT_OK(Put(QKey(101), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  std::unique_ptr<Iterator> iter1(db_->NewIterator(ro));
  std::unique_ptr<Iterator> iter2(db_->NewIterator(ro));
  HeadMarkTracker tracker;
  iter1->Seek(QKey(1));
  ASSERT_TRUE(iter1->Valid());
  ASSERT_EQ(QKey(10), iter1->key());
  iter2->Seek(QKey(101));
  ASSERT_TRUE(iter2->Valid());
  ASSERT_EQ(QKey(110), iter2->key());
  ASSERT_EQ(
      std::vector<HeadMarkView>({{QKey(1), QKey(10), QKey(1), false},
                                 {QKey(101), QKey(110), QKey(101), false}}),
      ActiveMarks());
  const size_t bytes = HeadMarkBytesAndBudget().first;
  for (int i = 0; i < 100; ++i) {
    iter1->Seek(QKey(1));
    ASSERT_TRUE(iter1->Valid());
    ASSERT_EQ(QKey(10), iter1->key());
    iter2->Seek(QKey(101));
    ASSERT_TRUE(iter2->Valid());
    ASSERT_EQ(QKey(110), iter2->key());
  }
  ASSERT_OK(iter1->status());
  ASSERT_OK(iter2->status());
  ASSERT_EQ(202, tracker.results.size());
  ASSERT_EQ(HeadMarkPublishResult::kRefusedOverlap, tracker.results.back());
  ASSERT_EQ(bytes, HeadMarkBytesAndBudget().first);
  ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  iter1.reset();
  iter2.reset();
  db_->ReleaseSnapshot(snap);

  // A scan at the latest sequence number of a third queue, q0200 to q0219,
  // drops both abandoned claims and publishes.
  for (int i = 200; i < 220; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 200; i < 210; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  tracker.Reset();
  ASSERT_EQ(QKey(210), SeekFirst(QKey(200)));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(
      std::vector<HeadMarkView>({{QKey(200), QKey(210), QKey(210), false}}),
      ActiveMarks());
}

TEST_F(DBHeadMarkTest, WriteInsideAbandonedClaimAllocatesNothing) {
  // An abandoned claim never becomes usable (see HeadMarkCell::abandoned), so
  // a live write inside it must not allocate a lowered mark. The setup is the
  // one of RepeatedOldSnapshotSeekAddsOneAbandonedClaim: a reader at an old
  // snapshot claims [q0001, q0010), and its walk stops at the newer put of
  // q0001, so it abandons the claim.
  DestroyAndReopen(HeadMarkOptions());
  // An SST, so that every scan builds the merging iterator.
  ASSERT_OK(Put("z", "v"));
  ASSERT_OK(Flush());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(1), "late"));
  {
    HeadMarkTracker tracker;
    ReadOptions ro;
    ro.snapshot = snap;
    ASSERT_EQ(QKey(10), SeekFirst(QKey(1), ro));
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kNoProgress},
        tracker.results);
  }
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(1), QKey(10), QKey(1), false}}),
            ActiveMarks());
  ASSERT_EQ(0, HeadMarkLoweringBytesAndBudget().first);

  // A live put inside the abandoned claim leaves the claim as it is and
  // allocates no lowered mark.
  ASSERT_OK(Put(QKey(5), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(1), QKey(10), QKey(1), false}}),
            ActiveMarks());
  ASSERT_EQ(0, HeadMarkLoweringBytesAndBudget().first);
  // Scans still find both late puts. The old reader converted q0002 to q0009
  // into a range tombstone. The put of q0005 is newer than that range
  // tombstone, so scans still return it.
  ASSERT_EQ(QKey(1), SeekFirst(QKey(1)));
  ASSERT_EQ(QKey(5), SeekFirst(QKey(2)));
}

TEST_F(DBHeadMarkTest, ExtensionInsideClaimChecksOnlyItsRun) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/30, /*deleted=*/20);
  // Two late puts after the snapshot. The snapshot scan claims ["q",
  // "q0020"), and its walk stops at the first of them, "q0005".
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(15), "late"));
  ASSERT_OK(Put(QKey(5), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(20), SeekFirst("q", ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(20), QKey(5), false}}),
            ActiveMarks());

  // A newer scan is sent by the mark to "q0005", sees "q0005" to "q0014"
  // deleted and stops at the live "q0015". Its run ends inside the claim, so
  // the mark may become usable only up to "q0015", never past it. The
  // snapshot scan converted ["q0000", "q0020") at its sequence number, and a
  // scan does not count covered tombstones, so "q0006" to "q0014" are deleted
  // again above it to make the run long enough.
  for (int i = 5; i < 15; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(15), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(20), QKey(15), false}}),
            ActiveMarks());
  ASSERT_EQ(QKey(15), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, ValidationWalkCapKeepsCheckedPart) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  // Before the walk, add more than kMaxHeadMarkWalk (16384) newer
  // deletions inside the claim, and a newer put outside it so that the walk
  // runs. The walk visits the two entries of "q0000" (the put and its
  // deletion) and then the new deletions, and stops at the 16385th entry,
  // which is new deletion 16382 (counting from 0).
  constexpr int kNewDeletions = 17000;
  auto key_between = [](int i) {
    char buf[32];
    snprintf(buf, sizeof(buf), "q0000_%05d", i);
    return std::string(buf);
  };
  bool written = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::PublishHeadMark:BeforeValidate", [&](void*) {
        if (written) {
          return;
        }
        written = true;
        WriteBatch batch;
        for (int i = 0; i < kNewDeletions; ++i) {
          ASSERT_OK(batch.Delete(key_between(i)));
        }
        ASSERT_OK(batch.Put("z", "v"));
        ASSERT_OK(db_->Write(WriteOptions(), &batch));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(written);
  ASSERT_EQ(
      std::vector<HeadMarkView>({{"q", QKey(10), key_between(16382), false}}),
      ActiveMarks());
  ASSERT_EQ(QKey(10), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, OlderSnapshotDoesNotUseMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Snapshot* snap = db_->GetSnapshot();
  // A newer write, so the mark below gets a larger seq than the snapshot.
  ASSERT_OK(Put("z", "v"));
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, ActiveMarks().size());

  HeadMarkTracker tracker;
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(10), SeekFirst("q", ro));
  ASSERT_EQ(0, tracker.uses);
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, ExcludedReadersDoNotUseMarks) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, ActiveMarks().size());

  HeadMarkTracker tracker;
  ReadOptions ignore_range_deletions;
  ignore_range_deletions.ignore_range_deletions = true;
  ASSERT_EQ(QKey(10), SeekFirst("q", ignore_range_deletions));
  // NewIterator() rejects table_filter while conversion is on, so turn
  // conversion off first. The memtable keeps its marks.
  ASSERT_OK(
      dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ASSERT_EQ(1, ActiveMarks().size());
  const std::function<bool(const TableProperties&)> keep_all =
      [](const TableProperties&) { return true; };
  ReadOptions table_filter;
  table_filter.table_filter = &keep_all;
  ASSERT_EQ(QKey(10), SeekFirst("q", table_filter));
  ASSERT_EQ(0, tracker.uses);
}

TEST_F(DBHeadMarkTest, IncompleteScanMakesNoMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  HeadMarkTracker tracker;
  ReadOptions ro;
  ro.max_skippable_internal_keys = 3;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  iter->Seek("q");
  ASSERT_TRUE(iter->status().IsIncomplete());
  ASSERT_TRUE(tracker.results.empty());
  ASSERT_TRUE(ActiveMarks().empty());
}

TEST_F(DBHeadMarkTest, OverlappingRunIsNotPublished) {
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Delete("p" + std::to_string(i)));
  }
  const Snapshot* snap = db_->GetSnapshot();
  // Two writes after the snapshot make the mark of "q" newer than it.
  ASSERT_OK(Put("q", "v"));
  ASSERT_OK(Delete("q"));
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  // A run from "p" at a snapshot older than the mark of "q" runs into that
  // mark, so it is not published. (A newer run whose claim holds the mark
  // would replace it, see ClaimFromQueueStartReplacesClaimInsideIt.)
  HeadMarkTracker tracker;
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(10), SeekFirst("p", ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{
          HeadMarkPublishResult::kRefusedOverlap},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
}

TEST_F(DBHeadMarkTest, FullTableDropsNewMarkUntilACellEmpties) {
  DestroyAndReopen(HeadMarkOptions());
  // 18 queues "a".."r"; each has 5 dead items and one live item.
  auto queue = [](int q) { return std::string(1, static_cast<char>('a' + q)); };
  for (int q = 0; q < 18; ++q) {
    for (int i = 0; i < 6; ++i) {
      ASSERT_OK(Put(queue(q) + std::to_string(i), "v"));
    }
    for (int i = 0; i < 5; ++i) {
      ASSERT_OK(Delete(queue(q) + std::to_string(i)));
    }
  }
  HeadMarkTracker tracker;
  for (int q = 0; q < 17; ++q) {
    ASSERT_EQ(queue(q) + "5", SeekFirst(queue(q)));
  }
  ASSERT_EQ(16, ActiveMarks().size());
  ASSERT_EQ(HeadMarkPublishResult::kRefusedFull, tracker.results.back());

  // A put at the start of queue "a" lowers its mark to nothing, which frees
  // its cell for the next new mark. Queue "q" cannot retry yet: its first
  // scan converted its run, and DBIter does not count covered tombstones, so
  // queue "q" needs more deletions first. The new mark goes to queue "r".
  ASSERT_OK(Put("a", "v"));
  tracker.Reset();
  ASSERT_EQ("r5", SeekFirst("r"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  const std::vector<HeadMarkView> marks = ActiveMarks();
  ASSERT_EQ(16, marks.size());
  ASSERT_EQ("b", marks.front().start);
  ASSERT_EQ("r", marks.back().start);
}

TEST_F(DBHeadMarkTest, ImmutableMemtableMarkIsUsed) {
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_TRUE(ActiveMarks().empty());

  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
  // A late put into the new memtable is found: marks only cover their own
  // memtable and older levels.
  ASSERT_OK(Put(QKey(5), "late"));
  ASSERT_EQ(QKey(5), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, NoPublishIntoImmutableMemtable) {
  // The iterator's active memtable becomes immutable before the scan. The
  // memtable list has already counted that memtable's memory, so the scan
  // must not publish into it.
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  HeadMarkTracker tracker;
  iter->Seek("q");
  ASSERT_OK(iter->status());
  ASSERT_EQ(QKey(10), iter->key());
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{
          HeadMarkPublishResult::kRefusedImmutable},
      tracker.results);
}

TEST_F(DBHeadMarkTest, MarkEndInNextPrefix) {
  Options options = PrefixFilterOptions(HeadMarkOptions());
  DestroyAndReopen(options);
  for (int i = 0; i < 6; ++i) {
    ASSERT_OK(Delete("qqqq" + std::to_string(i)));
  }
  ASSERT_OK(Put("rrrr0", "v"));
  // A total order scan publishes a mark that ends in the next prefix.
  ReadOptions total_order;
  total_order.total_order_seek = true;
  ASSERT_EQ("rrrr0", SeekFirst("qqqq", total_order));
  ASSERT_EQ(std::vector<HeadMarkView>({{"qqqq", "rrrr0", "rrrr0", false}}),
            ActiveMarks());
  // A prefix_same_as_start scan uses the mark and still stops at the end of
  // its prefix.
  HeadMarkTracker tracker;
  ReadOptions same_prefix;
  same_prefix.prefix_same_as_start = true;
  ASSERT_EQ("", SeekFirst("qqqq", same_prefix));
  ASSERT_EQ(1, tracker.uses);
  ASSERT_EQ("rrrr0", SeekFirst("rrrr", same_prefix));
}

TEST_F(DBHeadMarkTest, UpperBoundEndsClaimAtLastTombstone) {
  // A scan that stops at iterate_upper_bound ends its claim at its last
  // tombstone, not at the next key of the merged view. The memtable iterator
  // ignores the bound, so that key can be past a live SST key that the bound
  // hid. Here the L0 file holds the live key "q0004a", and the bound is
  // "q0004a". The scan sees the tombstones q0000 to q0004, and the next key of
  // the memtable is the tombstone of q0005.
  DestroyAndReopen(HeadMarkOptions());
  ASSERT_OK(Put("q0004a", "v"));
  ASSERT_OK(Flush());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Slice upper("q0004a");
  ReadOptions bounded;
  bounded.iterate_upper_bound = &upper;
  ASSERT_EQ("", SeekFirst("q", bounded));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(4), QKey(4), false}}),
            ActiveMarks());
  // A scan without the bound uses the mark and still finds the live key.
  HeadMarkTracker tracker;
  ASSERT_EQ("q0004a", SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);

  // A put at the claim end is outside the claim, so the mark stays, and the
  // next scan returns the put.
  ASSERT_OK(Put(QKey(4), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(4), QKey(4), false}}),
            ActiveMarks());
  ASSERT_EQ(QKey(4), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, LowerBoundStartsClaimAtBound) {
  // A claim starts at the seek key after iterate_lower_bound is applied. The
  // scan below seeks "a" with the lower bound "q", so it never reads the live
  // key "b". Its claim must start at "q", so that a scan without the bound
  // still finds "b".
  DestroyAndReopen(HeadMarkOptions());
  ASSERT_OK(Put("b", "v"));
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const Slice lower("q");
  ReadOptions bounded;
  bounded.iterate_lower_bound = &lower;
  ASSERT_EQ(QKey(10), SeekFirst("a", bounded));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  ASSERT_EQ("b", SeekFirst("a"));
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, IngestionClearsMarks) {
  // The ingested file holds "q", which is inside the mark ["q", "q0010") but
  // not in the memtable's key range, so the ingestion does not flush.
  enum class Mode { kNewSeqno, kSeqnoZero, kIngestBehind };
  for (Mode mode : {Mode::kNewSeqno, Mode::kSeqnoZero, Mode::kIngestBehind}) {
    SCOPED_TRACE(static_cast<int>(mode));
    Options options = HeadMarkOptions();
    options.cf_allow_ingest_behind = mode == Mode::kIngestBehind;
    DestroyAndReopen(options);
    MakeQueue(/*n=*/20, /*deleted=*/10);
    ASSERT_EQ(QKey(10), SeekFirst("q"));
    ASSERT_EQ(1, ActiveMarks().size());

    const std::string file = dbname_ + "/ingest.sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put("q", "ingested"));
      ASSERT_OK(writer.Finish());
    }
    // A snapshot makes the ingestion assign a new seqno. Without it, the file
    // goes to the last level with seqno 0.
    const Snapshot* snap =
        mode == Mode::kNewSeqno ? db_->GetSnapshot() : nullptr;
    IngestExternalFileOptions ifo;
    ifo.allow_global_seqno = mode == Mode::kNewSeqno;
    ifo.ingest_behind = mode == Mode::kIngestBehind;
    ASSERT_OK(db_->IngestExternalFile({file}, ifo));
    if (snap != nullptr) {
      db_->ReleaseSnapshot(snap);
    }
    ASSERT_TRUE(ActiveMarks().empty());
    ASSERT_EQ("q", SeekFirst("q"));
  }
}

TEST_F(DBHeadMarkTest, AtomicReplaceRangeIngestionClearsMarks) {
  // An ingestion with atomic_replace_range deletes the files inside the range
  // and adds its own file there. Like every ingestion, it clears the marks.
  // An L2 file holds "q-a", and the range tombstone ["q-", "q-z") of an L1
  // file hides it. The scan from "q" counts only the point tombstones q0000
  // to q0009, so its converted range tombstone starts at q0000, and its mark
  // covers ["q", q0010). The range ["q-", "q.") holds both files and no
  // memtable key or range tombstone ('-' and '.' sort before '0'), so the
  // ingestion deletes both files and does not flush.
  DestroyAndReopen(HeadMarkOptions());
  ASSERT_OK(Put("q-a", "old"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(2);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "q-",
                             "q-z"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  const std::string file = dbname_ + "/replace.sst";
  {
    SstFileWriter writer(EnvOptions(), CurrentOptions());
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("q-b", "new"));
    ASSERT_OK(writer.Finish());
  }
  IngestExternalFileArg arg;
  arg.column_family = db_->DefaultColumnFamily();
  arg.external_files = {file};
  arg.options.snapshot_consistency = false;
  arg.options.allow_global_seqno = true;
  arg.atomic_replace_range = {{"q-", "q."}};
  ASSERT_OK(db_->IngestExternalFiles({arg}));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ("q-b", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, IngestionRefusesStalePublishers) {
  Options options = HeadMarkOptions();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const std::string file = dbname_ + "/ingest.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("q", "ingested"));
    ASSERT_OK(writer.Finish());
  }
  // This iterator reads the Version before the ingestion.
  std::unique_ptr<Iterator> stale(db_->NewIterator(ReadOptions()));
  // This snapshot is older than the ingested file's seqno.
  const Snapshot* snap = db_->GetSnapshot();
  IngestExternalFileOptions ifo;
  ASSERT_OK(db_->IngestExternalFile({file}, ifo));

  HeadMarkTracker tracker;
  stale->Seek("q");
  ASSERT_OK(stale->status());
  ASSERT_EQ(QKey(10), stale->key());
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(10), SeekFirst("q", ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkPublishResult>(
                {HeadMarkPublishResult::kRefusedIngest,
                 HeadMarkPublishResult::kRefusedIngest}),
            tracker.results);
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ("q", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, IngestionDuringRaiseLeavesMarksCleared) {
  Options options = HeadMarkOptions();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/20, /*deleted=*/10);
  const std::string file = dbname_ + "/ingest.sst";
  {
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("q", "ingested"));
    ASSERT_OK(writer.Finish());
  }
  // The scan has allocated its raised mark but not yet taken the mark mutex.
  // The ingestion clears the table now, so the raise must find no cell. The
  // callback runs while the scan holds the memtable's immutable_mutex_ as a
  // reader. "q" sorts before every memtable key, so the ingestion does not
  // flush the memtable; a flush would wait for that lock and hang the test.
  bool ingested = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::RaiseHeadMarkUsableEnd:Allocated", [&](void*) {
        if (ingested) {
          return;
        }
        ingested = true;
        ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(ingested);
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ("q", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, HeadMarkDoesNotChangePinnedVersionAfterIngestion) {
  // Iterator A keeps the Version from before an ingestion and reads at the
  // ingested file's sequence number S (see IteratorWithOldVersionAtNewSeq()).
  // A must not publish a mark from that view, and a mark that a newer scan
  // publishes at S must not move A's seeks.
  Options options = HeadMarkOptions();
  DestroyAndReopen(options);
  CreateColumnFamilies({"other"}, options);
  // An SST file holds the live key q0005. The memtable deletes the keys
  // around it.
  ASSERT_OK(Put(QKey(5), "old"));
  ASSERT_OK(Flush());
  for (int i = 0; i < 10; ++i) {
    if (i != 5) {
      ASSERT_OK(Delete(QKey(i)));
    }
  }
  ASSERT_OK(Put(QKey(10), "v"));
  std::unique_ptr<Iterator> a =
      IteratorWithOldVersionAtNewSeq(options, /*deleted=*/QKey(5));
  ASSERT_NE(nullptr, a);

  HeadMarkTracker tracker;
  // A still sees q0005, and its publish is refused.
  a->Seek("q");
  ASSERT_OK(a->status());
  ASSERT_TRUE(a->Valid());
  ASSERT_EQ(QKey(5), a->key().ToString());
  ASSERT_EQ(std::vector<HeadMarkPublishResult>(
                {HeadMarkPublishResult::kRefusedIngest}),
            tracker.results);
  ASSERT_TRUE(ActiveMarks().empty());

  // A new scan sees the ingested delete and publishes ["q", q0010).
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  // A must not use that mark: it would move the seek in the SST file past
  // q0005.
  tracker.Reset();
  a->Seek("q");
  ASSERT_OK(a->status());
  ASSERT_TRUE(a->Valid());
  ASSERT_EQ(QKey(5), a->key().ToString());
  ASSERT_EQ(0, tracker.uses);
  // A new scan still uses the mark.
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, RepeatedIngestAndSeekBoundsHeadMarkMemory) {
  // Every ingestion clears the marks, and the next scan publishes the same
  // mark again. The memtable arena keeps the old marks until flush. No write
  // reaches the memtable, so nothing makes it flush. The head mark byte budget
  // stops the publishes; reads keep working.
  Options options = HeadMarkOptions();
  // Two tombstones make a run, so the run of the two deletes below makes a
  // mark on every scan.
  options.min_tombstones_for_range_conversion = 2;
  // A smaller write buffer gives smaller arena blocks, so the test can see
  // the memory growth.
  options.write_buffer_size = 4 << 20;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  // A long live key makes each mark copy its end key, which is large.
  const std::string live = "c" + std::string(4000, 'x');
  // A range tombstone older than the deletes covers none of them, but it
  // covers the range that each scan would convert, so no scan converts (see
  // MemTable::AddLogicallyRedundantRangeTombstone()). The deletes then stay
  // visible, and every scan sees the same run of two.
  ASSERT_OK(
      db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "b", live));
  ASSERT_OK(Put(live, "v"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Delete("bb"));
  ASSERT_EQ(live, SeekFirst("a"));
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  // The memtable property "rocksdb.cur-size-active-mem-table" is updated only
  // by writes, so read the arena usage directly.
  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(db_->DefaultColumnFamily())
          ->cfd();
  const size_t mem_before = cfd->mem()->ApproximateMemoryUsage();

  HeadMarkTracker tracker;
  constexpr int kRounds = 300;
  for (int i = 0; i < kRounds; ++i) {
    // Each file has its own key after the memtable keys, so the ingestion
    // neither flushes the memtable nor overlaps an earlier file.
    char key[16];
    snprintf(key, sizeof(key), "z%04d", i);
    const std::string file = dbname_ + "/ingest" + std::to_string(i) + ".sst";
    {
      SstFileWriter writer(EnvOptions(), options);
      ASSERT_OK(writer.Open(file));
      ASSERT_OK(writer.Put(key, "ingested"));
      ASSERT_OK(writer.Finish());
    }
    ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
    ASSERT_EQ(live, SeekFirst("a"));
  }
  // The first publishes succeed, the later ones run out of budget.
  ASSERT_EQ(HeadMarkPublishResult::kPublished, tracker.results.front());
  ASSERT_EQ(HeadMarkPublishResult::kRefusedBudget, tracker.results.back());
  // Without the budget, the memtable grows by more than 2 MB here.
  ASSERT_LT(cfd->mem()->ApproximateMemoryUsage(), mem_before + (1 << 20));
  ASSERT_EQ(0, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
  // The memtable was never flushed, which would have made an L0 file.
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
}

TEST_F(DBHeadMarkTest, SeekToEmptyKeyPublishesMark) {
  // The empty key is a valid seek target, so a mark can start at it. The copy
  // of the empty start has no bytes.
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(10), SeekFirst(""));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"", QKey(10), QKey(10), false}}),
            ActiveMarks());
  tracker.Reset();
  ASSERT_EQ(QKey(10), SeekFirst(""));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, HeadMarkBytesStayWithinBudget) {
  // A publish or a raise reserves the bytes that it allocates before it
  // allocates them, and is refused if they do not fit in the budget (see
  // MemTable::ReserveHeadMarkBytes()). The budget in these cases is
  // kHeadMarkBaseBudget (64 KB) plus the bytes of the memtable's entries.
  const std::string kLongPart(100 << 10, ' ');
  for (bool long_end : {false, true}) {
    SCOPED_TRACE(long_end ? "long end" : "long start");
    Options options = HeadMarkOptions();
    options.statistics = CreateDBStatistics();
    DestroyAndReopen(options);
    MakeQueue(/*n=*/10, /*deleted=*/10);
    // The first live key, which is the end of the claim.
    const std::string live = long_end ? QKey(10) + kLongPart : QKey(10);
    ASSERT_OK(Put(live, "v"));
    HeadMarkTracker tracker;
    if (long_end) {
      // The new claim copies `live` once, which fits: the memtable's entries
      // include `live`. The raise after the validation walk needs a second
      // copy of `live`, which does not fit, so nothing becomes usable and the
      // publish counts as refused.
      ASSERT_EQ(live, SeekFirst("q"));
      ASSERT_EQ(
          std::vector<HeadMarkPublishResult>{
              HeadMarkPublishResult::kRefusedBudget},
          tracker.results);
      ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
      ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
      ASSERT_EQ(std::vector<HeadMarkView>({{"q", live, "q", false}}),
                ActiveMarks());
    } else {
      // A seek target longer than the whole budget. ' ' sorts before '0', so
      // the target sorts before q0000. The new claim would copy the target,
      // so the publish is refused and stores nothing.
      ASSERT_EQ(live, SeekFirst("q" + kLongPart));
      ASSERT_EQ(
          std::vector<HeadMarkPublishResult>{
              HeadMarkPublishResult::kRefusedBudget},
          tracker.results);
      ASSERT_TRUE(ActiveMarks().empty());
      ASSERT_EQ(0, HeadMarkBytesAndBudget().first);
    }
    const std::pair<size_t, size_t> bytes = HeadMarkBytesAndBudget();
    ASSERT_LE(bytes.first, bytes.second);
  }
}

TEST_F(DBHeadMarkTest, LoweringBytesStayWithinCap) {
  // A claim ["a", a1999) gets puts of a1998 down to a0000, each one inside the
  // claim as lowered by the put before. Each put lowers the claim. The first
  // lowerings allocate a new lowered mark; once the lowered marks reach the
  // cap (MemTable::HeadMarkLoweringBudget()), a put ends the claim with the
  // cell's empty claim instead, and the mark bytes stop growing. Each put adds
  // fewer entry bytes than 8 lowered marks, so the cap grows slower than the
  // lowered marks and is reached. Reads stay correct, and the next scan
  // publishes a new claim.
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  auto akey = [](int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "a%04d", i);
    return std::string(buf);
  };
  constexpr int kKeys = 2000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(akey(i), "v"));
  }
  for (int i = 0; i < kKeys - 1; ++i) {
    ASSERT_OK(Delete(akey(i)));
  }
  ASSERT_EQ(akey(kKeys - 1), SeekFirst("a"));
  ASSERT_EQ(std::vector<HeadMarkView>(
                {{"a", akey(kKeys - 1), akey(kKeys - 1), false}}),
            ActiveMarks());

  const size_t bytes_before = HeadMarkBytesAndBudget().first;
  for (int i = kKeys - 2; i >= 0; --i) {
    ASSERT_OK(Put(akey(i), "late"));
  }
  // 1999 lowerings would allocate about 1999 marks without the cap.
  const std::pair<size_t, size_t> lowering = HeadMarkLoweringBytesAndBudget();
  ASSERT_LE(lowering.first, lowering.second);
  ASSERT_LT(lowering.first, (kKeys - 1) * sizeof(MemTableHeadMark));
  ASSERT_LE(HeadMarkBytesAndBudget().first - bytes_before, lowering.second);
  ASSERT_EQ(std::vector<HeadMarkView>({{"a", "a", "a", true}}), ActiveMarks());
  ASSERT_EQ(akey(0), SeekFirst("a"));

  // The ended claim moves no seek. After deletes of a0000 to a0009, the next
  // scan publishes a new claim over the ended one.
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Delete(akey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(akey(10), SeekFirst("a"));
  ASSERT_EQ(0, tracker.uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"a", akey(10), akey(10), false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, FewLatePutsPerScanNeverReachLoweringCap) {
  // A queue where only a few puts in each scan interval land inside the claim
  // keeps lowering its claim for the life of the memtable. Each round puts and
  // deletes one random key inside the claim ["a", a1000), which lowers the
  // claim, then writes 32 other keys, then scans from "a". The scan extends the
  // lowered claim back to a1000. After more rounds than the fixed part of the
  // lowering cap allows (kHeadMarkLoweringBudget, 64 KB, about 900 lowerings),
  // the claim is still not ended, because the cap grows with the entry bytes
  // of the other writes.
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  DestroyAndReopen(HeadMarkOptions());
  auto akey = [](int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "a%04d", i);
    return std::string(buf);
  };
  constexpr int kDead = 1000;
  for (int i = 0; i <= kDead; ++i) {
    ASSERT_OK(Put(akey(i), "v"));
  }
  for (int i = 0; i < kDead; ++i) {
    ASSERT_OK(Delete(akey(i)));
  }
  ASSERT_EQ(akey(kDead), SeekFirst("a"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"a", akey(kDead), akey(kDead), false}}),
            ActiveMarks());

  constexpr int kRounds = 1100;
  constexpr int kOtherPuts = 32;
  const std::string other_value(32, 'x');
  for (int r = 0; r < kRounds; ++r) {
    const std::string late = akey(static_cast<int>(rnd.Uniform(kDead)));
    ASSERT_OK(Put(late, "late"));
    ASSERT_OK(Delete(late));
    for (int j = 0; j < kOtherPuts; ++j) {
      char buf[16];
      snprintf(buf, sizeof(buf), "z%06d", r * kOtherPuts + j);
      ASSERT_OK(Put(buf, other_value));
    }
    HeadMarkTracker tracker;
    ASSERT_EQ(akey(kDead), SeekFirst("a"));
    ASSERT_EQ(1, tracker.uses);
  }
  const std::pair<size_t, size_t> lowering = HeadMarkLoweringBytesAndBudget();
  ASSERT_EQ(kRounds * sizeof(MemTableHeadMark), lowering.first);
  ASSERT_GT(lowering.first, size_t{64} << 10);
  ASSERT_LE(lowering.first, lowering.second);
  ASSERT_EQ(std::vector<HeadMarkView>({{"a", akey(kDead), akey(kDead), false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, RaiseFailsAfterCapEndsClaim) {
  // With the lowering cap used up, a put inside a claim during an extension's
  // validation walk stores the cell's empty claim. The raise compares the
  // cell's mark with the extended claim, so it fails, and the mark does not
  // skip the late put.
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/20, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  for (int i = 10; i < 14; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  // Use up the cap with a claim over "a" keys and puts that lower it. Every
  // write grows the cap by its entry bytes / 8, so stop at the put that ends
  // the claim, and write nothing else before the late put below.
  auto akey = [](int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "a%04d", i);
    return std::string(buf);
  };
  constexpr int kKeys = 2000;
  for (int i = 0; i < kKeys; ++i) {
    ASSERT_OK(Put(akey(i), "v"));
  }
  for (int i = 0; i < kKeys - 1; ++i) {
    ASSERT_OK(Delete(akey(i)));
  }
  ASSERT_EQ(akey(kKeys - 1), SeekFirst("a"));
  const HeadMarkView ended{"a", "a", "a", true};
  int i = kKeys - 2;
  for (; i >= 0 && !(ActiveMarks().front() == ended); --i) {
    ASSERT_OK(Put(akey(i), "late"));
  }
  ASSERT_GE(i, 0);
  ASSERT_EQ(ended, ActiveMarks().front());
  // This check guards the test's precondition: the late put of QKey(5) grows
  // the cap by less than 8 bytes, so a new lowered mark still does not fit.
  const std::pair<size_t, size_t> lowering = HeadMarkLoweringBytesAndBudget();
  ASSERT_LT(lowering.second - lowering.first + 8, sizeof(MemTableHeadMark));

  bool put_done = false;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::PublishHeadMark:BeforeValidate", [&](void*) {
        if (!put_done) {
          put_done = true;
          ASSERT_OK(Put(QKey(5), "late"));
        }
      });
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(14), SeekFirst("q"));
  ASSERT_TRUE(put_done);
  ASSERT_EQ(1, tracker.uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{
          HeadMarkPublishResult::kRefusedChanged},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({ended, {"q", "q", "q", true}}),
            ActiveMarks());
  ASSERT_EQ(QKey(5), SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, DeleteFilesInRangeClearsMarks) {
  // DeleteFilesInRange() can remove an SST file whose range tombstone hides an
  // older key, so the key becomes visible again with no new sequence number.
  // A mark that a scan published while the key was hidden must not skip it.
  DestroyAndReopen(HeadMarkOptions());
  MakeKeyHiddenByL1File();
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(10), SeekFirst("q"));
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  DeleteL1File();
  ASSERT_EQ("old", Get("q0"));
  ASSERT_TRUE(ActiveMarks().empty());
  // A new scan sees "q0" and stops there.
  ASSERT_EQ("q0", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, DeleteFilesInRangeRefusesOlderVersion) {
  // An iterator created before DeleteFilesInRange() keeps the Version that
  // has the deleted file, so it does not see "q0". Its publish is refused,
  // because its mark would make newer readers skip "q0".
  DestroyAndReopen(HeadMarkOptions());
  MakeKeyHiddenByL1File();
  std::unique_ptr<Iterator> old_iter(db_->NewIterator(ReadOptions()));
  DeleteL1File();
  {
    HeadMarkTracker tracker;
    old_iter->Seek("q");
    ASSERT_OK(old_iter->status());
    ASSERT_TRUE(old_iter->Valid());
    ASSERT_EQ(QKey(10), old_iter->key().ToString());
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{
            HeadMarkPublishResult::kRefusedIngest},
        tracker.results);
  }
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ("q0", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, DeleteFilesInRangeDoesNotWaitForLowering) {
  // DeleteFilesInRange() clears the marks while it holds the DB mutex. It does
  // not stop the writers, so a writer can be lowering a mark at the same time,
  // and a lowering allocates its new mark while it holds head_mark_mu_. The
  // clear must not wait for that writer.
  DestroyAndReopen(HeadMarkOptions());
  MakeKeyHiddenByL1File();
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  // The writer pauses inside its lowering, which holds head_mark_mu_, until
  // the test releases it. Every wait is bounded, so a hang fails the test.
  std::promise<void> lowering;
  std::promise<void> release;
  std::shared_future<void> release_future = release.get_future().share();
  std::atomic<bool> once{false};
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::LowerHeadMarks:Lower", [&](void*) {
        if (!once.exchange(true)) {
          lowering.set_value();
          // Longer than the wait for the deletion below, so the writer still
          // holds head_mark_mu_ if the deletion waits for it.
          release_future.wait_for(std::chrono::minutes(10));
        }
      });
  SyncPoint::GetInstance()->EnableProcessing();
  port::Thread writer([&]() { EXPECT_OK(Put(QKey(5), "v2")); });
  bool released = false;
  Defer cleanup([&]() {
    if (!released) {
      release.set_value();
    }
    if (writer.joinable()) {
      writer.join();
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  ASSERT_EQ(std::future_status::ready,
            lowering.get_future().wait_for(std::chrono::minutes(5)));

  std::future<Status> deleted = std::async(std::launch::async, [&]() {
    const Slice begin("q");
    const Slice end("q1");
    return DeleteFilesInRange(db_.get(), db_->DefaultColumnFamily(), &begin,
                              &end);
  });
  // The deletion finishes while the writer still holds head_mark_mu_. It
  // writes the MANIFEST, so the wait is long enough for a slow CI host.
  const std::future_status deleted_status =
      deleted.wait_for(std::chrono::minutes(5));
  released = true;
  release.set_value();
  writer.join();
  ASSERT_EQ(std::future_status::ready, deleted_status);
  ASSERT_OK(deleted.get());
  ASSERT_EQ(0, NumTableFilesAtLevel(1));

  // The writer lowered the mark in the cleared table, which no reader sees.
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ("old", Get("q0"));
  ASSERT_EQ("v2", Get(QKey(5)));
  ASSERT_EQ("q0", SeekFirst("q"));
}

TEST_F(DBHeadMarkTest, DroppedKeyInsideMarkDoesNotStartConversion) {
  // A mark of the older immutable memtable M1 moves the seek of M1 and of the
  // older levels to the mark's usable end q0010, while the newer immutable
  // memtable M2 is sought at the target. M2 holds q0003..q0008 and a
  // DeleteRange over them, so the merging iterator drops those keys, and the
  // run could start at q0003. The keys of M1 between q0003 and q0010 were
  // only skipped by the mark, so the conversion must not start below q0010.
  // Here that leaves an empty range, so nothing is converted.
  Options options = HeadMarkOptions();
  // Keep both immutable memtables in memory.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/30, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 3; i <= 8; ++i) {
    ASSERT_OK(Put(QKey(i), "v2"));
  }
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             QKey(3), QKey(9)));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  // The mutable memtable must not be empty for a conversion.
  ASSERT_OK(Put("z", "v"));

  std::vector<std::pair<std::string, std::string>> ranges;
  uint64_t dropped_added = 0;
  {
    HeadMarkTracker tracker;
    SyncPoint::GetInstance()->SetCallBack(
        "MemTable::AddLogicallyRedundantRangeTombstone:AddRange",
        [&](void* arg) {
          auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
          ranges.emplace_back(range->first.ToString(),
                              range->second.ToString());
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBIter::AddDroppedCountToRun",
        [&](void* arg) { dropped_added += *static_cast<uint64_t*>(arg); });
    ASSERT_EQ(QKey(10), SeekFirst("q"));
    ASSERT_EQ(1, tracker.uses);
  }
  // The run counted the 6 drops of M2, but no range was inserted.
  ASSERT_EQ(6, dropped_added);
  ASSERT_TRUE(ranges.empty());
  for (int i = 10; i < 30; ++i) {
    ASSERT_EQ("v", Get(QKey(i)));
  }
}

TEST_F(DBHeadMarkTest, DroppedOnlyRunPublishesMark) {
  // A forward run made only of dropped keys ends at saved_key_ (see point 5
  // of "Dropped keys in a conversion run" in db/db_iter.h), so it publishes a
  // mark like a run of point tombstones. The immutable memtable M1 holds
  // q0000..q0009 and a DeleteRange over them, so the merging iterator drops
  // them. A scan at a snapshot then reaches q0015, whose only version is
  // newer than the snapshot, and stops at the end of the data or at the
  // upper bound. The run ends at q0015, and the mark claims [q, q0015).
  for (bool use_bound : {false, true}) {
    SCOPED_TRACE(use_bound ? "upper bound" : "end of scan");
    Options options = HeadMarkOptions();
    // Keep the immutable memtable in memory.
    options.max_write_buffer_number = 4;
    options.min_write_buffer_number_to_merge = 3;
    DestroyAndReopen(options);
    for (int i = 0; i < 10; ++i) {
      ASSERT_OK(Put(QKey(i), "v"));
    }
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               QKey(0), QKey(100)));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // A write before the snapshot, so that the snapshot is not older than the
    // active memtable, which marks and conversions require.
    ASSERT_OK(Put("a", "va"));
    const Snapshot* snap = db_->GetSnapshot();
    // Not visible at the snapshot.
    ASSERT_OK(Put(QKey(15), "after"));
    if (use_bound) {
      // Past the upper bound of the scan below.
      ASSERT_OK(Put(QKey(60), "past"));
    }

    HeadMarkTracker tracker;
    ReadOptions ro;
    ro.snapshot = snap;
    std::string upper_key = QKey(50);
    Slice upper = upper_key;
    if (use_bound) {
      ro.iterate_upper_bound = &upper;
    }
    ASSERT_EQ("", SeekFirst("q", ro));
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
    ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(15), QKey(15), false}}),
              ActiveMarks());
    db_->ReleaseSnapshot(snap);

    // A seek at the latest sequence number moves over the dropped keys with
    // the mark and finds q0015.
    tracker.Reset();
    ASSERT_EQ(QKey(15), SeekFirst("q"));
    ASSERT_EQ(1, tracker.uses);

    // A late put inside the claim lowers the mark, so the next seek finds it.
    ASSERT_OK(Put(QKey(5), "late"));
    ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), true}}),
              ActiveMarks());
    ASSERT_EQ(QKey(5), SeekFirst("q"));

    std::vector<std::pair<std::string, std::string>> expected = {
        {"a", "va"}, {QKey(5), "late"}, {QKey(15), "after"}};
    if (use_bound) {
      expected.emplace_back(QKey(60), "past");
    }
    std::vector<std::pair<std::string, std::string>> scanned;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      scanned.emplace_back(iter->key().ToString(), iter->value().ToString());
    }
    ASSERT_OK(iter->status());
    iter.reset();
    ASSERT_EQ(expected, scanned);
    for (int i = 0; i < 20; ++i) {
      std::string expected_value = i == 5    ? "late"
                                   : i == 15 ? "after"
                                             : "NOT_FOUND";
      ASSERT_EQ(expected_value, Get(QKey(i))) << i;
    }
  }
}

TEST_F(DBHeadMarkTest, ReverseDroppedOnlyRunPublishesMark) {
  // The reverse form of DroppedOnlyRunPublishesMark. A reverse run made only
  // of dropped keys starts at the smallest dropped key (see point 4 of
  // "Dropped keys in a conversion run" in db/db_iter.h) and publishes a
  // reverse mark like a run of point tombstones. The immutable memtable M1
  // holds q0010..q0019 and a DeleteRange over them, so the merging iterator
  // drops them. SeekForPrev("q1") drops q0019..q0010 and stops at the live
  // key q0005 in the mutable memtable. The mark claims ("q0005", "q1"].
  Options options = HeadMarkOptions();
  // Keep the immutable memtable in memory.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             QKey(10), QKey(20)));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(5), "v5"));

  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekForPrevLast("q1"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(5), QKey(5), false}}),
            ActiveMarks(HeadMarkDirection::kReverse));
  ASSERT_TRUE(ActiveMarks().empty());

  // The next seek moves down over the dropped keys with the mark and finds
  // q0005.
  tracker.Reset();
  ASSERT_EQ(QKey(5), SeekForPrevLast("q1"));
  ASSERT_EQ(1, tracker.reverse_uses);

  // A late put inside the claim lowers the mark, so the next seek finds it.
  ASSERT_OK(Put(QKey(15), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(15), QKey(15), true}}),
            ActiveMarks(HeadMarkDirection::kReverse));
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));

  const std::vector<std::pair<std::string, std::string>> expected = {
      {QKey(5), "v5"}, {QKey(15), "late"}};
  std::vector<std::pair<std::string, std::string>> scanned;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    scanned.emplace_back(iter->key().ToString(), iter->value().ToString());
  }
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_EQ(expected, scanned);
  for (int i = 0; i < 20; ++i) {
    std::string expected_value = i == 5 ? "v5" : i == 15 ? "late" : "NOT_FOUND";
    ASSERT_EQ(expected_value, Get(QKey(i))) << i;
  }
}

TEST_F(DBHeadMarkTest, FIFOCompactionPublishesNoMark) {
  // FIFO compaction deletes old SST files and does not clear the marks, so
  // marks are off for it. Ordinary conversion still runs.
  Options options = HeadMarkOptions();
  options.compaction_style = kCompactionStyleFIFO;
  options.num_levels = 1;
  options.max_open_files = -1;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/11, /*deleted=*/10);
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(10), SeekFirst("q"));
    // The scan does not try to publish.
    ASSERT_TRUE(tracker.results.empty());
  }
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ(1, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));
}

TEST_F(DBHeadMarkTest, MemPurgePublishesNoMark) {
  // MemPurge runs the compaction filter, which can make an older key visible
  // again. It installs its output memtable while it holds the DB mutex, so it
  // cannot take ingest_sst_lock to clear the marks. So marks are off for a
  // memtable created while experimental_mempurge_threshold > 0. Ordinary
  // conversion still runs.
  Options options = HeadMarkOptions();
  options.experimental_mempurge_threshold = 1.0;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  ASSERT_FALSE(ActiveMemHeadMarksEnabled());
  MakeQueue(/*n=*/11, /*deleted=*/10);
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(10), SeekFirst("q"));
    // The scan does not try to publish.
    ASSERT_TRUE(tracker.results.empty());
  }
  ASSERT_TRUE(ActiveMarks().empty());
  ASSERT_EQ(1, options.statistics->getTickerCount(
                   READ_PATH_RANGE_TOMBSTONES_INSERTED));

  // With the threshold back at 0, the next memtable keeps marks.
  ASSERT_OK(dbfull()->SetOptions({{"experimental_mempurge_threshold", "0"}}));
  ASSERT_FALSE(ActiveMemHeadMarksEnabled());
  ASSERT_OK(Flush());
  ASSERT_TRUE(ActiveMemHeadMarksEnabled());
}

TEST_F(DBHeadMarkTest, ConversionDoesNotCoverKeysThatAMarkSkipped) {
  // A mark of an immutable memtable moves the seek of that memtable and of
  // the older levels, while the active memtable is sought at the target. A
  // run that starts at a tombstone of the active memtable inside the mark's
  // usable range must not convert over the keys that only the mark skipped.
  // A conversion over the skipped key q0015 would delete a key that Get()
  // returns.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeWrongMark(&filter));

  // After a memtable switch, the mark is in an immutable memtable. The
  // active memtable gets a deleted q0003 and deletes of q0020-q0022. The next
  // scan starts its run at q0003, but the mark moved the older levels to
  // q0020, so the conversion must start at q0020.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(3), "late"));
  ASSERT_OK(Delete(QKey(3)));
  for (int i = 20; i <= 22; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(23), SeekFirst("q"));
    ASSERT_EQ(1, tracker.uses);
  }
  ASSERT_EQ("old", Get(QKey(15)));
  ASSERT_OK(Flush());
  Reopen(options);
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBHeadMarkTest, NewClaimDoesNotCoverKeysThatAnOlderMarkSkipped) {
  // A mark of an immutable memtable moves a seek, and the scan then publishes
  // a new claim into the active memtable. The scan did not read the keys
  // that the older mark skipped, so the new claim must start where that mark
  // moved the seek. Otherwise a wrong mark (here q0015, see MakeWrongMark())
  // would live on in the new claim after its memtable is flushed.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeWrongMark(&filter));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the wrong mark. A task that blocks the only
  // flush thread keeps that memtable readable until the scan has published.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));

  // The new active memtable gets a deleted q0003 and deletes of q0020 to
  // q0022, a run of 4 tombstones. The older mark moves the seek to q0020.
  ASSERT_OK(Put(QKey(3), "late"));
  ASSERT_OK(Delete(QKey(3)));
  for (int i = 20; i <= 22; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(23), SeekFirst("q"));
    ASSERT_EQ(1, tracker.uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(20), QKey(23), QKey(23), false}}),
            ActiveMarks());

  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  // Only the new claim is left, and it does not cover q0015.
  ASSERT_EQ(QKey(15), SeekFirst("q"));
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBHeadMarkTest,
       ExtensionAtMergedKeyDoesNotCoverKeysThatAnOlderMarkSkipped) {
  // A mark of an immutable memtable moves a seek from "q" to q0020, and the
  // merged position q0020 is in the active memtable's claim [q0020, q0024),
  // so that claim moves the seek on to q0024. The scan extends that claim. It
  // did not read the keys that the older mark skipped, so neither the
  // extension nor the conversion may cover them. Otherwise the wrong mark
  // (here q0015, see MakeWrongMark()) would live on in the active memtable
  // after the immutable memtable is flushed.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeWrongMark(&filter));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the wrong mark. A task that blocks the only
  // flush thread keeps that memtable readable until the scans have published.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  Defer wake_up([&]() {
    blocker.WakeUp();
    blocker.WaitUntilDone();
  });

  // The new active memtable gets the live keys q0024 to q0030 and deletes of
  // q0020 to q0023. The older mark moves the seek to q0020, and the scan
  // publishes the new claim [q0020, q0024).
  for (int i = 24; i <= 30; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 20; i <= 23; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(24), SeekFirst("q"));
    ASSERT_EQ(1, tracker.uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(20), QKey(24), QKey(24), false}}),
            ActiveMarks());

  // After deletes of q0024 to q0027, both marks move the next seek, and the
  // scan extends the active memtable's claim, which keeps its start q0020.
  for (int i = 24; i <= 27; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(28), SeekFirst("q"));
    ASSERT_EQ(2, tracker.uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(20), QKey(28), QKey(28), false}}),
            ActiveMarks());

  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  // Neither the claim nor a converted range tombstone covers q0015.
  ASSERT_EQ(QKey(15), SeekFirst("q"));
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBHeadMarkTest, ScanMovedByTwoMarksPublishesNewClaim) {
  // A mark of the active memtable moves the seek to q0005, and then a mark of
  // the immutable memtable moves it to q0020. The scan did not read q0006 to
  // q0019 in the immutable memtable and the older levels, so it must not
  // extend the active memtable's mark over them. It publishes a new claim
  // that starts at q0020.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  for (int i = 0; i < 40; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 5; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(20), SeekFirst(QKey(5)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(5), QKey(20), QKey(20), false}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  // The new memtable gets the mark ["q", q0005), which ends at a late put.
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_OK(Put(QKey(5), "late"));
  ASSERT_EQ(QKey(5), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), false}}),
            ActiveMarks());

  // The run after the two marks is q0005 and q0020 to q0023.
  ASSERT_OK(Delete(QKey(5)));
  for (int i = 20; i < 24; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(24), SeekFirst("q"));
  ASSERT_EQ(2, tracker.uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(5), QKey(5), false},
                                       {QKey(20), QKey(24), QKey(24), false}}),
            ActiveMarks());
}

TEST_F(DBHeadMarkTest, ClaimFromQueueStartReplacesClaimInsideIt) {
  // An immutable memtable's mark ["q", q0010) moves a seek, so the scan
  // publishes [q0010, q0020) into the active memtable. After the immutable
  // memtable is flushed, a seek from "q" no longer skips anything. Its claim
  // ["q", q0024) holds the claim [q0010, q0020), and it must replace it, or
  // the queue start would get no mark until the active memtable is flushed.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/40, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the mark. A task that blocks the only flush
  // thread keeps that memtable readable until the scan has published.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(20), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(20), QKey(20), false}}),
            ActiveMarks());
  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());

  // Both scans converted their runs, so the next scan does not count the
  // keys up to q0019. The consumer deletes q0020 to q0023 for a run of 4.
  for (int i = 20; i < 24; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(24), SeekFirst("q"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(24), QKey(24), false}}),
            ActiveMarks());
  tracker.Reset();
  ASSERT_EQ(QKey(24), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, ImmutableMarkThenActiveMarkMovesSeek) {
  // While an immutable memtable's mark moves a seek from "q" to q0010, the
  // active memtable's mark starts at q0010, so it does not contain "q". After
  // the seek, the merged position is in the active memtable's mark, so the
  // active memtable and the older levels seek again to that mark's usable
  // end. The scan then steps only over the new deletes and extends the active
  // memtable's mark, instead of stepping over all of that memtable's deletes
  // and publishing a new claim each time. The lookup runs before the
  // merging iterator drops the active memtable's keys that its converted
  // range tombstones cover, because it drops them one at a time.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/60, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the mark ["q", q0010). A task that blocks
  // the only flush thread keeps that memtable readable during the scans.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  Defer wake_up([&]() {
    blocker.WakeUp();
    blocker.WaitUntilDone();
  });

  // The first batch of deletes gets the new claim [q0010, q0020). After each
  // batch, a put of "z" makes the scan read at a sequence number above every
  // delete of the batch. So the scan's converted range tombstone covers each
  // delete of its run, also the last one, and the active memtable's claim
  // holds no entry that the tombstone leaves visible.
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_OK(Put("z", "v"));
  ASSERT_EQ(QKey(20), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(20), QKey(20), false}}),
            ActiveMarks());

  // Each later batch of 10 deletes extends that claim. The scan steps over
  // only the 10 new point tombstones.
  SetPerfLevel(kEnableCount);
  Defer perf_off([]() { SetPerfLevel(kDisable); });
  for (int batch = 2; batch <= 4; ++batch) {
    SCOPED_TRACE("batch " + std::to_string(batch));
    for (int i = batch * 10; i < batch * 10 + 10; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    ASSERT_OK(Put("z", "v"));
    HeadMarkTracker tracker;
    get_perf_context()->Reset();
    ASSERT_EQ(QKey(batch * 10 + 10), SeekFirst("q"));
    ASSERT_EQ(10, get_perf_context()->internal_delete_skipped_count);
    ASSERT_EQ(2, tracker.uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
        tracker.results);
    ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(batch * 10 + 10),
                                          QKey(batch * 10 + 10), false}}),
              ActiveMarks());
  }
}

TEST_F(DBHeadMarkTest, MergedKeyLookupDoesNotMoveOlderLevelsBack) {
  // The lookup at the merged position must not seek an older level back past
  // a deletion that a newer level already skipped. Here the merged position
  // is a range tombstone start of the immutable memtable that lies before the
  // levels' seek keys.
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  // Immutable memtable: a scan from q0050 converts [q0100, q0900) and claims
  // [q0050, q0900). A late put of q0200 lowers the claim to [q0050, q0200).
  for (int i = 100; i < 104; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  ASSERT_OK(Put(QKey(900), "v"));
  for (int i = 100; i < 104; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(900), SeekFirst(QKey(50)));
  ASSERT_EQ(
      std::vector<HeadMarkView>({{QKey(50), QKey(900), QKey(900), false}}),
      ActiveMarks());
  ASSERT_OK(Put(QKey(200), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(50), QKey(200), QKey(200), true}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  // Active memtable: q0010 to q0013 and q0200 to q0203 are deleted, and
  // q0500 is live. A scan from "q" first reaches the delete of q0010, which
  // no mark contains, so no mark moves it, and it claims ["q", q0500).
  for (int i : {10, 11, 12, 13, 200, 201, 202, 203}) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_OK(Put(QKey(500), "v"));
  ASSERT_EQ(QKey(500), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(500), QKey(500), false}}),
            ActiveMarks());

  // The active memtable's mark moves every level from "q" to q0500. The
  // immutable memtable's range tombstone [q0100, q0900) starts after "q", so
  // the seek adds its start q0100 to the heap, and q0100 becomes the merged
  // position. The immutable memtable's mark contains q0100. Seeking that
  // memtable to the mark's usable end q0200 would show the put of q0200, whose
  // deletion the active memtable has already skipped.
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(500), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
  ASSERT_EQ("NOT_FOUND", Get(QKey(200)));
}

TEST_F(DBHeadMarkTest, MergedKeyLookupSkipsMarksOfOlderLevels) {
  // The lookup at the merged position must not use the mark of a memtable
  // older than the merged position's level. A newer memtable's mark can have
  // moved that older memtable's level past the older mark's usable end, and
  // seeking it back would show keys that the newer memtable deletes. Three
  // memtables take part, from the oldest: B, A and the active memtable.
  Options options = HeadMarkOptions();
  // TEST_SwitchMemtable() schedules no flush, so B and A stay in memory.
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  // Memtable B holds q0000 to q0039 and deletes q0000 to q0009. A scan from
  // q0003 steps over the run q0003 to q0009 and gives B the mark
  // [q0003, q0010).
  MakeQueue(/*n=*/40, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst(QKey(3)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(3), QKey(10), QKey(10), false}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  // Memtable A deletes q0010 to q0019. B's mark does not contain "q", so a
  // scan from "q" steps over all deletes and gives A the mark ["q", q0020).
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(20), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(20), QKey(20), false}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  std::string num_imm;
  ASSERT_TRUE(db_->GetProperty("rocksdb.num-immutable-mem-table", &num_imm));
  ASSERT_EQ("2", num_imm);

  // The active memtable puts q0005 again. A seek from "q" uses A's mark, so
  // A's level and B's level are sought to q0020. The merged position is then
  // q0005 in the active memtable, and B's mark contains it. B is older than
  // the active memtable, so the lookup must not seek B's level back to q0010.
  ASSERT_OK(Put(QKey(5), "late"));
  const std::vector<std::string> expected = {QKey(5), QKey(20), QKey(21)};
  auto first_keys = [&](bool seek) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    if (seek) {
      iter->Seek("q");
    } else {
      iter->SeekToFirst();
    }
    std::vector<std::string> keys;
    for (; iter->Valid() && keys.size() < expected.size(); iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
    EXPECT_OK(iter->status());
    return keys;
  };
  HeadMarkTracker tracker;
  ASSERT_EQ(expected, first_keys(/*seek=*/true));
  ASSERT_EQ(1, tracker.uses);
  ASSERT_EQ(expected, first_keys(/*seek=*/false));
  ASSERT_EQ("NOT_FOUND", Get(QKey(10)));
}

TEST_F(DBHeadMarkTest, MarkMovesOnlyItsOwnLevel) {
  // A memtable's mark moves the seek of its own level and of older levels,
  // never of a newer level. SetOptions() can make a newer memtable without
  // marks above an older memtable with marks.
  Options options = HeadMarkOptions();
  // TEST_SwitchMemtable() schedules no flush, so the first memtable stays in
  // memory.
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/30, /*deleted=*/10);
  ASSERT_EQ(QKey(10), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(10), QKey(10), false}}),
            ActiveMarks());

  // With the threshold at 0, the memtable after the switch keeps no marks.
  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_FALSE(ActiveMemHeadMarksEnabled());

  // The new active memtable puts q0005 again. The immutable memtable's mark
  // ["q", q0010) moves the immutable memtable's level and the older levels to
  // q0010, but not the active memtable's level, so the seek finds q0005.
  ASSERT_OK(Put(QKey(5), "late"));
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekFirst("q"));
  ASSERT_EQ(1, tracker.uses);
}

TEST_F(DBHeadMarkTest, ConversionLimitAppliesOnlyInSeekDirection) {
  // An immutable memtable's mark moves a Seek() to q0050 in that memtable and
  // the older levels. The active memtable holds the live keys q0040 and q0060
  // and deletes q0045-q0055, from the smallest up. The seek lands at q0040.
  // Next() crosses the run, but the scan did not read the older levels below
  // q0050, so it converts only [q0050, q0060). Prev() switches direction,
  // which seeks every level again from q0060, so the run read backward
  // converts all of [q0045, q0060). Its first tombstone q0055 has the scan's
  // own seqno, so the range from Next() does not cover it.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 10; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_OK(Put(QKey(50), "v"));
  ASSERT_EQ(QKey(50), SeekFirst("q"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q", QKey(50), QKey(50), false}}),
            ActiveMarks());
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(40), "v"));
  ASSERT_OK(Put(QKey(60), "v"));
  for (int i = 45; i <= 55; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }

  HeadMarkTracker tracker;
  std::vector<std::pair<std::string, std::string>> ranges;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::AddLogicallyRedundantRangeTombstone:AddRange", [&](void* arg) {
        const auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
        ranges.emplace_back(range->first.ToString(), range->second.ToString());
      });
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek("q");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(40), iter->key().ToString());
  ASSERT_EQ(1, tracker.uses);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(60), iter->key().ToString());
  std::vector<std::pair<std::string, std::string>> expected = {
      {QKey(50), QKey(60)}};
  ASSERT_EQ(expected, ranges);
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(40), iter->key().ToString());
  ASSERT_OK(iter->status());
  expected.emplace_back(QKey(45), QKey(60));
  ASSERT_EQ(expected, ranges);
}

TEST_F(DBHeadMarkTest, IngestionClearsMarksOnlyIfEnabled) {
  // With conversion off, no memtable has head marks, so the ingestion does
  // not visit the memtables. After the option is turned on, the next active
  // memtable has marks enabled, and every later ingestion clears the marks.
  Options options = HeadMarkOptions();
  options.min_tombstones_for_range_conversion = 0;
  DestroyAndReopen(options);
  int clears = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "ColumnFamilyData::ClearHeadMarks:Clear", [&](void*) { ++clears; });
  SyncPoint::GetInstance()->EnableProcessing();
  int files = 0;
  auto ingest = [&]() {
    const std::string file = dbname_ + "/ingest" + std::to_string(files++);
    SstFileWriter writer(EnvOptions(), options);
    ASSERT_OK(writer.Open(file));
    ASSERT_OK(writer.Put("a", "v"));
    ASSERT_OK(writer.Finish());
    ASSERT_OK(db_->IngestExternalFile({file}, IngestExternalFileOptions()));
  };
  ASSERT_OK(Put("k", "v"));
  ASSERT_OK(Flush());
  ingest();
  ASSERT_EQ(0, clears);
  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "4"}}));
  ingest();
  ASSERT_EQ(0, clears);
  ASSERT_OK(Put("k", "v"));
  ASSERT_OK(Flush());
  ingest();
  ASSERT_EQ(1, clears);
  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ingest();
  ASSERT_EQ(2, clears);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(DBHeadMarkTest, RandomQueueMatchesModel) {
  // A producer appends items, a consumer deletes the oldest ones, and late
  // items arrive inside the dead prefix. Every scan from the queue start must
  // return the oldest live item, with marks published, used and lowered on
  // the way. Memtable switches and snapshot reads are mixed in.
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  Options options = HeadMarkOptions();
  // TEST_SwitchMemtable() does not schedule a flush, so allow enough
  // immutable memtables that a manual Flush() never waits for a stall to end.
  options.max_write_buffer_number = 64;
  // Compactions keep the L0 file count below the write stop trigger.
  options.disable_auto_compactions = false;
  DestroyAndReopen(options);

  std::set<int> live;
  int next = 0;
  HeadMarkTracker tracker;
  for (int step = 0; step < 20000; ++step) {
    const uint32_t op = rnd.Uniform(100);
    if (op < 40) {
      ASSERT_OK(Put(QKey(next), "v"));
      live.insert(next++);
    } else if (op < 75) {
      if (!live.empty()) {
        ASSERT_OK(Delete(QKey(*live.begin())));
        live.erase(live.begin());
      }
    } else if (op < 80) {
      // A late item inside the dead prefix.
      if (!live.empty() && *live.begin() > 0) {
        const int k = static_cast<int>(rnd.Uniform(*live.begin()));
        ASSERT_OK(Put(QKey(k), "late"));
        live.insert(k);
      }
    } else if (op < 81) {
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    } else if (op < 82) {
      ASSERT_OK(Flush());
    } else if (op < 85) {
      const Snapshot* snap = db_->GetSnapshot();
      const std::string expected = live.empty() ? "" : QKey(*live.begin());
      // A newer write before the queue range, so the snapshot is older than
      // the latest sequence number.
      ASSERT_OK(Put("a", "v"));
      ReadOptions ro;
      ro.snapshot = snap;
      ASSERT_EQ(expected, SeekFirst("q", ro));
      db_->ReleaseSnapshot(snap);
    } else {
      const std::string expected = live.empty() ? "" : QKey(*live.begin());
      ASSERT_EQ(expected, SeekFirst("q"));
    }
  }
  // The run must have exercised the marks.
  ASSERT_GT(tracker.uses, 0);
  ASSERT_FALSE(tracker.results.empty());
}

TEST_F(DBHeadMarkTest, RandomQueueWithOptionChangesMatchesModel) {
  // Like RandomQueueMatchesModel, but up to 3 immutable memtables stay in
  // memory, and SetOptions() changes the threshold and turns marks off and on
  // during the run. So a seek reads several memtables with marks, and
  // memtables without marks above memtables with marks. Seeks start at the
  // queue start or at a random key, and each one checks up to 3 keys against
  // the model. Point deletes inside the queue, DeleteRange() and Get() are
  // mixed in.
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  Options options = HeadMarkOptions();
  // TEST_SwitchMemtable() schedules no flush. The test keeps at most 3
  // immutable memtables, so 3 immutable memtables and the active memtable
  // never reach this limit, and no write stalls.
  options.max_write_buffer_number = 8;
  // Compactions keep the L0 file count below the write stop trigger.
  options.disable_auto_compactions = false;
  DestroyAndReopen(options);

  constexpr size_t kMaxImmutableMemtables = 3;
  constexpr size_t kKeysPerSeek = 3;
  // The live keys and their values.
  std::map<int, std::string> live;
  int next = 0;
  // Returns the up to kKeysPerSeek keys at or after `target`.
  auto read_keys = [&](const std::string& target, const ReadOptions& ro) {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    std::vector<std::string> keys;
    for (iter->Seek(target); iter->Valid() && keys.size() < kKeysPerSeek;
         iter->Next()) {
      keys.push_back(iter->key().ToString());
    }
    EXPECT_OK(iter->status());
    return keys;
  };
  auto model_keys = [&](int from) {
    std::vector<std::string> keys;
    for (auto it = live.lower_bound(from);
         it != live.end() && keys.size() < kKeysPerSeek; ++it) {
      keys.push_back(QKey(it->first));
    }
    return keys;
  };
  HeadMarkTracker tracker;
  for (int step = 0; step < 15000; ++step) {
    SCOPED_TRACE("step=" + std::to_string(step));
    const uint32_t op = rnd.Uniform(100);
    if (op < 30) {
      ASSERT_OK(Put(QKey(next), "v"));
      live[next++] = "v";
    } else if (op < 55) {
      if (!live.empty()) {
        ASSERT_OK(Delete(QKey(live.begin()->first)));
        live.erase(live.begin());
      }
    } else if (op < 60) {
      // A late item inside the dead prefix.
      if (!live.empty() && live.begin()->first > 0) {
        const int k = static_cast<int>(rnd.Uniform(live.begin()->first));
        ASSERT_OK(Put(QKey(k), "late"));
        live[k] = "late";
      }
    } else if (op < 63) {
      // A delete inside the queue, which leaves a hole after the head.
      if (next > 0) {
        const int k = static_cast<int>(rnd.Uniform(next));
        ASSERT_OK(Delete(QKey(k)));
        live.erase(k);
      }
    } else if (op < 64) {
      if (next > 0) {
        const int begin = static_cast<int>(rnd.Uniform(next));
        const int end = begin + 1 + static_cast<int>(rnd.Uniform(10));
        ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                   QKey(begin), QKey(end)));
        live.erase(live.lower_bound(begin), live.lower_bound(end));
      }
    } else if (op < 67) {
      uint64_t num_imm = 0;
      ASSERT_TRUE(
          db_->GetIntProperty("rocksdb.num-immutable-mem-table", &num_imm));
      if (num_imm < kMaxImmutableMemtables) {
        ASSERT_OK(dbfull()->TEST_SwitchMemtable());
      } else {
        ASSERT_OK(Flush());
      }
    } else if (op < 68) {
      ASSERT_OK(Flush());
    } else if (op < 70) {
      // With a threshold of 0, the memtables created after the change keep
      // no marks.
      if (rnd.OneIn(2)) {
        const uint32_t threshold = rnd.OneIn(3) ? 0 : 4;
        ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion",
                                    std::to_string(threshold)}}));
      } else {
        ASSERT_OK(db_->SetOptions({{"range_conversion_head_marks",
                                    rnd.OneIn(3) ? "false" : "true"}}));
      }
    } else if (op < 73) {
      const Snapshot* snap = db_->GetSnapshot();
      const std::vector<std::string> expected = model_keys(0);
      // A newer write before the queue range, so the snapshot is older than
      // the latest sequence number.
      ASSERT_OK(Put("a", "v"));
      ReadOptions ro;
      ro.snapshot = snap;
      ASSERT_EQ(expected, read_keys("q", ro));
      db_->ReleaseSnapshot(snap);
    } else if (op < 78) {
      if (next > 0) {
        const int k = static_cast<int>(rnd.Uniform(next));
        const auto it = live.find(k);
        ASSERT_EQ(it == live.end() ? "NOT_FOUND" : it->second, Get(QKey(k)));
      }
    } else if (op < 88) {
      // A seek from a random key, which can publish a mark that starts
      // inside the dead head.
      const int k = static_cast<int>(rnd.Uniform(next + 1));
      ASSERT_EQ(model_keys(k), read_keys(QKey(k), ReadOptions()));
    } else {
      ASSERT_EQ(model_keys(0), read_keys("q", ReadOptions()));
    }
  }
  // The run must have exercised the marks.
  ASSERT_GT(tracker.uses, 0);
  ASSERT_FALSE(tracker.results.empty());
}

TEST_F(DBHeadMarkTest, ConcurrentQueueSeekMatchesFullScan) {
  // Producers, consumers and scanners run at the same time, so marks are
  // published, used and lowered while writers insert. Each scanner takes a
  // snapshot and compares Seek("q"), which can use a mark, with SeekToFirst(),
  // which never uses a mark, at that snapshot. The DB holds only queue keys,
  // so both must return the same key.
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  // gtest prints a SCOPED_TRACE only for failures in this thread, so print
  // the seed for the failures in the other threads too.
  fprintf(stderr, "ConcurrentQueueSeekMatchesFullScan seed=%u\n", seed);
  Options options = HeadMarkOptions();
  options.allow_concurrent_memtable_write = true;
  DestroyAndReopen(options);

  // Six digits keep the keys of all items in queue order.
  auto key = [](int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "q%06d", i);
    return std::string(buf);
  };
  // The producers stop after this many items, which bounds the dead prefix
  // that each SeekToFirst() walks. The test is much slower under TSAN, so
  // under TSAN it does a tenth of the work to stay within the 60 s test limit.
#ifdef __SANITIZE_THREAD__
  constexpr int kWorkDivisor = 10;
#else
  constexpr int kWorkDivisor = 1;
#endif
  constexpr int kMaxItems = 12000 / kWorkDivisor;
  constexpr int kComparisonsPerScanner = 1000 / kWorkDivisor;
  std::atomic<int> next{0};
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> uses{0};
  SyncPoint::GetInstance()->SetCallBack(
      "MergingIterator::SeekOverHeadMark",
      [&](void*) { uses.fetch_add(1, std::memory_order_relaxed); });
  SyncPoint::GetInstance()->EnableProcessing();

  std::vector<port::Thread> writers;
  for (int t = 0; t < 2; ++t) {
    // A producer appends single items and batches of 12 items, which take the
    // batch path that lowers marks by key range. A late item revives a key
    // in the dead prefix.
    writers.emplace_back([&, t]() {
      Random rnd(seed + t);
      while (!stop.load() && next.load() < kMaxItems) {
        const uint32_t op = rnd.Uniform(16);
        if (op == 0) {
          WriteBatch batch;
          const int first = next.fetch_add(12);
          for (int i = first; i < first + 12; ++i) {
            ASSERT_OK(batch.Put(key(i), "v"));
          }
          ASSERT_OK(db_->Write(WriteOptions(), &batch));
        } else if (op == 1) {
          ASSERT_OK(
              Put(key(static_cast<int>(rnd.Uniform(next.load() + 1))), "late"));
        } else {
          ASSERT_OK(Put(key(next.fetch_add(1)), "v"));
        }
      }
    });
  }
  for (int t = 0; t < 2; ++t) {
    // A consumer deletes the oldest live item.
    writers.emplace_back([&]() {
      while (!stop.load()) {
        std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
        iter->Seek("q");
        ASSERT_OK(iter->status());
        if (iter->Valid()) {
          ASSERT_OK(Delete(iter->key().ToString()));
        }
      }
    });
  }
  // The scanners collect each mismatch, and the main thread checks them, so
  // the failure message has the seed.
  port::Mutex mismatches_mu;
  std::vector<std::string> mismatches;
  std::vector<port::Thread> scanners;
  for (int t = 0; t < 3; ++t) {
    scanners.emplace_back([&]() {
      for (int i = 0; i < kComparisonsPerScanner; ++i) {
        const Snapshot* snap = db_->GetSnapshot();
        ReadOptions ro;
        ro.snapshot = snap;
        std::unique_ptr<Iterator> seek(db_->NewIterator(ro));
        seek->Seek("q");
        std::unique_ptr<Iterator> full(db_->NewIterator(ro));
        full->SeekToFirst();
        const bool status_ok = seek->status().ok() && full->status().ok();
        const std::string seek_result = !seek->status().ok()
                                            ? seek->status().ToString()
                                        : seek->Valid() ? seek->key().ToString()
                                                        : "end";
        const std::string full_result = !full->status().ok()
                                            ? full->status().ToString()
                                        : full->Valid() ? full->key().ToString()
                                                        : "end";
        seek.reset();
        full.reset();
        db_->ReleaseSnapshot(snap);
        if (!status_ok || seek_result != full_result) {
          MutexLock l(&mismatches_mu);
          mismatches.push_back("Seek: " + seek_result +
                               ", SeekToFirst: " + full_result);
          return;
        }
      }
    });
  }
  for (port::Thread& t : scanners) {
    t.join();
  }
  stop.store(true);
  for (port::Thread& t : writers) {
    t.join();
  }
  ASSERT_EQ(std::vector<std::string>(), mismatches);

  // The threads above may finish without any seek that a mark moved, because
  // that depends on timing. So check one use without other threads. After
  // the flush, the active memtable has no mark. Five new items follow every
  // other key, and the four oldest live items are deleted, so a scan from
  // "q" ends its run at a live item after at least 4 new tombstones. Its
  // mark moves the next seek.
  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(Put(key(kMaxItems + 100 + i), "v"));
  }
  ASSERT_OK(Flush());
  std::vector<std::string> oldest;
  {
    // SeekToFirst() neither uses nor publishes a mark.
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid() && oldest.size() < 5;
         iter->Next()) {
      oldest.push_back(iter->key().ToString());
    }
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(5, oldest.size());
  for (int i = 0; i < 4; ++i) {
    ASSERT_OK(Delete(oldest[i]));
  }
  uses.store(0);
  ASSERT_EQ(oldest[4], SeekFirst("q"));
  ASSERT_EQ(0, uses.load());
  ASSERT_EQ(oldest[4], SeekFirst("q"));
  ASSERT_EQ(1, uses.load());
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

// Reverse marks (see "Reverse marks" at MemTableHeadMark). In these tests the
// queue is consumed from its largest key: "q0010" to "q0019" are deleted and
// "q0000" to "q0009" are live.
class DBReverseHeadMarkTest : public DBHeadMarkTest {
 public:
  void MakeReverseQueue() {
    for (int i = 0; i < 20; ++i) {
      ASSERT_OK(Put(QKey(i), "v"));
    }
    for (int i = 10; i < 20; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
  }
  static constexpr HeadMarkDirection kReverse = HeadMarkDirection::kReverse;

  // A queue consumed from the largest key, with deletes among the 4 largest
  // live items and no late items (items written above the largest live item).
  // After every scan, the scan returns the largest live item and no fragment
  // of the active memtable has more than one seqno. At the end, Get() of every
  // key matches the model, so no conversion deleted a live key. Each seek kind
  // starts with a fresh database, so each one publishes and reuses its own
  // marks and converted ranges. seed drives the random operations. Adds the
  // number of claim extensions of the active memtable (see
  // HeadMarkTracker::claim_extensions) to *claim_extensions.
  void CheckRandomReverseQueueConversionsDoNotNest(uint32_t seed,
                                                   int* claim_extensions) {
    SCOPED_TRACE("seed=" + std::to_string(seed));
    Random rnd(seed);
    for (const bool seek_to_last : {false, true}) {
      SCOPED_TRACE(seek_to_last ? "SeekToLast" : "SeekForPrev");
      Options options = HeadMarkOptions();
      // See RandomQueueMatchesModel.
      options.max_write_buffer_number = 64;
      options.disable_auto_compactions = false;
      options.statistics = CreateDBStatistics();
      DestroyAndReopen(options);
      std::set<int> live;
      std::set<int> deleted;
      // Items are added downward from 9999.
      int next = 9999;
      HeadMarkTracker tracker;
      int switches = 0;
      for (int step = 0; step < 4000; ++step) {
        const uint32_t op = rnd.Uniform(100);
        if (op < 45) {
          if (next >= 0) {
            ASSERT_OK(Put(QKey(next), "v"));
            live.insert(next--);
          }
        } else if (op < 90) {
          if (!live.empty()) {
            const int skip = static_cast<int>(rnd.Uniform(
                static_cast<int>(std::min<size_t>(4, live.size()))));
            auto it = std::prev(live.end(), 1 + skip);
            ASSERT_OK(Delete(QKey(*it)));
            deleted.insert(*it);
            live.erase(it);
          }
        } else if (op < 91) {
          // TEST_SwitchMemtable() does not schedule a flush. Flush on every
          // 16th switch, so the immutable memtables never reach
          // max_write_buffer_number, which would stop the writes.
          if (++switches % 16 == 0) {
            ASSERT_OK(Flush());
          } else {
            ASSERT_OK(dbfull()->TEST_SwitchMemtable());
          }
        } else {
          const std::string expected = live.empty() ? "" : QKey(*live.rbegin());
          ASSERT_EQ(expected,
                    seek_to_last ? SeekToLastBelow("r") : SeekForPrevLast("r"));
          ASSERT_NO_FATAL_FAILURE(AssertOneSeqnoPerFragment());
        }
      }
      for (const int k : live) {
        ASSERT_EQ("v", Get(QKey(k))) << k;
      }
      for (const int k : deleted) {
        ASSERT_EQ("NOT_FOUND", Get(QKey(k))) << k;
      }
      ASSERT_GT(tracker.reverse_uses, 0);
      *claim_extensions += tracker.claim_extensions;
    }
  }

  // One (start, end, seqno) entry per fragment and seqno of the active
  // memtable's range tombstones, in fragment order, newest seqno first. It
  // asks for a refreshed cache, so it also sees the conversions that did not
  // invalidate the cache (see the option
  // range_tombstone_conversion_cache_invalidation_threshold).
  using RangeDels =
      std::vector<std::tuple<std::string, std::string, SequenceNumber>>;
  RangeDels ActiveRangeDels() {
    auto* cfh = static_cast_with_check<ColumnFamilyHandleImpl>(
        db_->DefaultColumnFamily());
    std::unique_ptr<FragmentedRangeTombstoneIterator> iter(
        cfh->cfd()->mem()->NewRangeTombstoneIterator(
            ReadOptions(), kMaxSequenceNumber, /*immutable_memtable=*/false,
            /*refresh_if_lagging=*/true));
    RangeDels dels;
    if (iter == nullptr) {
      return dels;
    }
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      dels.emplace_back(iter->start_key().ToString(),
                        iter->end_key().ToString(), iter->seq());
    }
    return dels;
  }

  // Asserts that no fragment of the active memtable has more than one seqno,
  // that is, that the converted range tombstones do not nest.
  void AssertOneSeqnoPerFragment() {
    const RangeDels dels = ActiveRangeDels();
    for (size_t i = 1; i < dels.size(); ++i) {
      ASSERT_NE(std::get<0>(dels[i - 1]), std::get<0>(dels[i]))
          << "fragment with more than one seqno at " << std::get<0>(dels[i]);
    }
  }

  // The reverse form of MakeWrongMark(). Makes the active memtable's reverse
  // mark ("q0010", "q1"] wrong: it skips q0015, but Get(q0015) returns "old".
  // L2 holds q0015 = "old". The scans see a delete of q0015 in L0 and publish
  // and extend the mark over it, and then `filter` drops that delete in a
  // compaction into L1. The memtable keeps the live keys q0007 to q0010. The
  // DB must be open with WrongMarkOptions(filter).
  void MakeReverseWrongMark(HeadMarkSkipFilter* filter) {
    ASSERT_OK(Put(QKey(15), "old"));
    ASSERT_OK(Flush());
    MoveFilesToLevel(2);
    // An L0 file deletes q0015. Its "p" makes the filter skip that delete.
    ASSERT_OK(Put("p", "x"));
    ASSERT_OK(Delete(QKey(15)));
    ASSERT_OK(Flush());
    for (int i : {7, 8, 9, 10, 24, 25, 26, 27, 28, 29, 30}) {
      ASSERT_OK(Put(QKey(i), "v"));
    }
    for (int i = 25; i <= 30; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    ASSERT_EQ(QKey(24), SeekForPrevLast("q1"));
    // A late put lowers the mark to ("q0025", "q1"]. The next scan, sent by
    // the lowered mark, sees a run of 3 deletes (q0025, q0024 and the L0
    // delete of q0015), which is below the threshold of 4. It extends the
    // mark down to q0010 and converts nothing, so no range tombstone covers
    // q0015.
    ASSERT_OK(Put(QKey(25), "late"));
    ASSERT_OK(Delete(QKey(25)));
    ASSERT_OK(Delete(QKey(24)));
    ASSERT_EQ(QKey(10), SeekForPrevLast("q1"));
    ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(10), QKey(10), false}}),
              ActiveMarks(kReverse));

    // The filter drops the delete of q0015, so Get() returns the old value
    // again, but the mark still skips q0015.
    ColumnFamilyMetaData meta;
    db_->GetColumnFamilyMetaData(&meta);
    ASSERT_EQ(1, meta.levels[0].files.size());
    filter->enabled = true;
    ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                                {meta.levels[0].files[0].name}, 1));
    filter->enabled = false;
    ASSERT_EQ("old", Get(QKey(15)));
    ASSERT_EQ(QKey(10), SeekForPrevLast("q1"));
  }
};

TEST_F(DBReverseHeadMarkTest, SeekForPrevPublishesInclusiveMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  // The mark claims ("q0009", "q0019"], stored in descending order.
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(9), QKey(9), false}}),
            ActiveMarks(kReverse));
  ASSERT_TRUE(ActiveMarks().empty());

  tracker.Reset();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(15)));
  ASSERT_EQ(2, tracker.reverse_uses);
  ASSERT_EQ(0, tracker.uses);
  // A seek from above the mark finds the tombstone of q0019 first. The mark
  // contains that merged position, so the seek uses the mark there.
  ASSERT_EQ(QKey(9), SeekForPrevLast("q1"));
  ASSERT_EQ(3, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, LowerBoundEndsMarkAtLowestTombstone) {
  // A reverse scan that stops at a key below iterate_lower_bound ends its mark
  // at the lowest tombstone of the run, which the mark excludes. This rule is
  // defensive. A child iterator that stopped early at the bound would not
  // have read every key between the bound and the stop key. No child iterator
  // stops early in reverse today, so the mark could also end at the stop key,
  // but the scan does not rely on that (see DBIter::MaybePublishHeadMark()).
  // In this test the bound is "q0012", so the run is "q0019" down to "q0012",
  // and the scan stops at "q0011", the next key below the bound.
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  const std::string lower = QKey(12);
  const Slice lower_slice(lower);
  ReadOptions ro;
  ro.iterate_lower_bound = &lower_slice;
  ASSERT_EQ("", SeekForPrevLast(QKey(19), ro));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(12), QKey(12), false}}),
            ActiveMarks(kReverse));
  // A scan without the bound uses the mark and still finds "q0009".
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, PrevAfterLiveSeekForPrevPublishesNothing) {
  // Only the tombstone run right after a seek may publish a mark, because the
  // mark claims every key from the seek key down to the end of that run. A
  // SeekForPrev() that finds a live key first leaves no such run. A later
  // Prev() then reads a run below that live key. If that run published a mark
  // from the seek key, the mark would claim the live key, and later scans
  // would skip it. So Prev() must stop the scan from publishing.
  // In this test "q0020" is live, "q0010" to "q0019" are deleted, and "q0009"
  // is live.
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  ASSERT_OK(Put(QKey(20), "v"));
  {
    HeadMarkTracker tracker;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekForPrev(QKey(25));
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(20), iter->key());
    iter->Prev();
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(9), iter->key());
    // The run below "q0020" did not follow the seek, so the scan did not try
    // to publish a mark.
    ASSERT_TRUE(tracker.results.empty());
  }
  ASSERT_TRUE(ActiveMarks(kReverse).empty());
  ASSERT_EQ(QKey(20), SeekForPrevLast(QKey(25)));
}

TEST_F(DBReverseHeadMarkTest, RunToEndOfDataEndsMarkAtLowestTombstone) {
  // When a reverse run reaches the end of the data, the scan stops at the
  // lowest tombstone of the run, and the mark excludes it. In this test every
  // key from "q0000" to "q0009" is deleted.
  DestroyAndReopen(HeadMarkOptions());
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ("", SeekForPrevLast(QKey(9)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(9), QKey(0), QKey(0), false}}),
            ActiveMarks(kReverse));
  HeadMarkTracker tracker;
  ASSERT_EQ("", SeekForPrevLast(QKey(9)));
  ASSERT_EQ(1, tracker.reverse_uses);
  // A put inside the claim lowers the mark, and the next scan finds the key.
  ASSERT_OK(Put(QKey(5), "late"));
  ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(9)));
}

TEST_F(DBReverseHeadMarkTest, ExtensionInsideClaimChecksOnlyItsRun) {
  DestroyAndReopen(HeadMarkOptions());
  for (int i = 0; i < 30; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 10; i < 30; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  // Two late puts after the snapshot. The snapshot scan claims ("q0009",
  // "q0029"], and its walk down from "q0029" stops at "q0025".
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(15), "late"));
  ASSERT_OK(Put(QKey(25), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(29), ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(29), QKey(9), QKey(25), false}}),
            ActiveMarks(kReverse));

  // A newer scan is sent by the mark to "q0025", sees "q0025" down to "q0016"
  // deleted and stops at the live "q0015", inside the claim. The mark becomes
  // usable only down to "q0015". The deletions are repeated above the
  // snapshot scan's converted range tombstone, so that the scan counts them.
  for (int i = 16; i < 26; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(15), SeekForPrevLast(QKey(29)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(29), QKey(9), QKey(15), false}}),
            ActiveMarks(kReverse));
  ASSERT_EQ(QKey(15), SeekForPrevLast(QKey(29)));
}

// A prefix scan that leaves its prefix backward stops at a key of another
// prefix. Its mark must not claim the keys between that key and the run: an
// SST prefix filter can hide a whole prefix there.
TEST_F(DBReverseHeadMarkTest, PrefixScanMarkStaysInsidePrefix) {
  Options options = HeadMarkOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.prefix_extractor.reset(NewFixedPrefixTransform(1));
  options.statistics = CreateDBStatistics();
  BlockBasedTableOptions table_options;
  table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
  table_options.whole_key_filtering = false;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  DestroyAndReopen(options);
  // The SST holds only prefix "b".
  ASSERT_OK(Put("b5", "vb"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("a0", "va"));
  for (const char* k : {"a1", "a2", "c1", "c2"}) {
    ASSERT_OK(Delete(k));
  }
  HeadMarkTracker tracker;

  // The prefix filter makes the SST skip the seek. The scan visits "c2" and
  // "c1", then stops at "a2" outside its prefix.
  ReadOptions prefix_ro;
  prefix_ro.prefix_same_as_start = true;
  ASSERT_EQ("", SeekForPrevLast("c9", prefix_ro));
  ASSERT_GT(options.statistics->getTickerCount(NON_LAST_LEVEL_SEEK_FILTERED) +
                options.statistics->getTickerCount(LAST_LEVEL_SEEK_FILTERED),
            0);
  // The mark ends at the lowest tombstone of the run, not at "a2".
  ASSERT_EQ(std::vector<HeadMarkView>({{"c9", "c1", "c1", false}}),
            ActiveMarks(kReverse));

  // A total order scan finds "b5", and no conversion hides it.
  ReadOptions total_ro;
  total_ro.total_order_seek = true;
  ASSERT_EQ("b5", SeekForPrevLast("c9", total_ro));
  ASSERT_EQ("vb", Get("b5"));
  ASSERT_OK(Flush());
  ASSERT_EQ("vb", Get("b5"));
  ASSERT_EQ("b5", SeekForPrevLast("c9", total_ro));
}

TEST_F(DBReverseHeadMarkTest, SeekToLastPublishesExclusiveMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  // "q0020" is the upper bound. It is live, but the scan excludes it.
  ASSERT_OK(Put(QKey(20), "v"));
  ASSERT_EQ(QKey(9), SeekToLastBelow(QKey(20)));
  const std::vector<HeadMarkView> expected(
      {{QKey(20), QKey(9), QKey(9), false, /*start_exclusive=*/true}});
  ASSERT_EQ(expected, ActiveMarks(kReverse));

  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(9), SeekToLastBelow(QKey(20)));
  ASSERT_EQ(1, tracker.reverse_uses);
  // SeekForPrev("q0020") includes "q0020", which the mark does not claim, so
  // it must not use the mark.
  ASSERT_EQ(QKey(20), SeekForPrevLast(QKey(20)));
  ASSERT_EQ(1, tracker.reverse_uses);
  // A put at the exclusive start does not change the mark.
  ASSERT_OK(Put(QKey(20), "v2"));
  ASSERT_EQ(expected, ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, ValidationSkipsVersionsOfExclusiveStart) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  ASSERT_OK(Put(QKey(20), "v"));
  // The scan reads at this snapshot. After it, more than kMaxHeadMarkWalk
  // (16384) versions of the upper bound "q0020" make the validation walk run.
  // The claim excludes "q0020", so the walk must step over none of them.
  const Snapshot* snap = db_->GetSnapshot();
  constexpr int kVersions = 17000;
  WriteBatch batch;
  for (int i = 0; i < kVersions; ++i) {
    ASSERT_OK(batch.Put(QKey(20), "v"));
  }
  ASSERT_OK(db_->Write(WriteOptions(), &batch));
  std::vector<std::string> steps;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::ValidateHeadMarkRange:Step", [&](void* arg) {
        steps.push_back(static_cast<Slice*>(arg)->ToString());
      });
  SyncPoint::GetInstance()->EnableProcessing();
  const std::string upper_bound = QKey(20);
  const Slice ub(upper_bound);
  ReadOptions ro;
  ro.snapshot = snap;
  ro.iterate_upper_bound = &ub;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    iter->SeekToLast();
    ASSERT_OK(iter->status());
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(QKey(9), iter->key());
  }
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  db_->ReleaseSnapshot(snap);
  // The walk visits the put and the deletion of each key from "q0019" down to
  // "q0010", and stops at "q0009", the end of the claim.
  std::vector<std::string> expected;
  for (int i = 19; i >= 10; --i) {
    expected.push_back(QKey(i));
    expected.push_back(QKey(i));
  }
  expected.push_back(QKey(9));
  ASSERT_EQ(expected, steps);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(20), QKey(9), QKey(9), false,
                                        /*start_exclusive=*/true}}),
            ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, ReverseMarkDoesNotChangePinnedVersion) {
  // The reverse form of HeadMarkDoesNotChangePinnedVersionAfterIngestion:
  // iterator A keeps the Version from before an ingestion and reads at the
  // ingested file's sequence number.
  Options options = HeadMarkOptions();
  DestroyAndReopen(options);
  CreateColumnFamilies({"other"}, options);
  // An SST file holds the live key q0005. The memtable deletes the keys
  // around it, and q0000 is live.
  ASSERT_OK(Put(QKey(5), "old"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put(QKey(0), "v"));
  for (int i = 1; i < 10; ++i) {
    if (i != 5) {
      ASSERT_OK(Delete(QKey(i)));
    }
  }
  std::unique_ptr<Iterator> a =
      IteratorWithOldVersionAtNewSeq(options, /*deleted=*/QKey(5));
  ASSERT_NE(nullptr, a);

  HeadMarkTracker tracker;
  // A still sees q0005, and its publish is refused.
  a->SeekForPrev(QKey(9));
  ASSERT_OK(a->status());
  ASSERT_TRUE(a->Valid());
  ASSERT_EQ(QKey(5), a->key().ToString());
  ASSERT_EQ(std::vector<HeadMarkPublishResult>(
                {HeadMarkPublishResult::kRefusedIngest}),
            tracker.results);
  ASSERT_TRUE(ActiveMarks(kReverse).empty());

  // A new scan sees the ingested delete and publishes (q0000, q0009].
  ASSERT_EQ(QKey(0), SeekForPrevLast(QKey(9)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(9), QKey(0), QKey(0), false}}),
            ActiveMarks(kReverse));

  // A must not use that mark.
  tracker.Reset();
  a->SeekForPrev(QKey(9));
  ASSERT_OK(a->status());
  ASSERT_TRUE(a->Valid());
  ASSERT_EQ(QKey(5), a->key().ToString());
  ASSERT_EQ(0, tracker.reverse_uses);
  ASSERT_EQ(QKey(0), SeekForPrevLast(QKey(9)));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, LatePutLowersReverseMark) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  // A late item inside the claim moves the claim's lower end up to it.
  ASSERT_OK(Put(QKey(15), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(15), QKey(15), true}}),
            ActiveMarks(kReverse));
  ASSERT_EQ(QKey(15), SeekForPrevLast(QKey(19)));

  // After the consumer deletes it, one tombstone extends the lowered mark.
  HeadMarkTracker tracker;
  ASSERT_OK(Delete(QKey(15)));
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(9), QKey(9), false}}),
            ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, ScanSentByReverseMarkExtendsIt) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  for (int i = 6; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(1, tracker.reverse_uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(5), QKey(5), false}}),
            ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, ReverseValidationStopsAtNewerLiveEntry) {
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  // A put after the scan's snapshot is invisible to the scan, so the scan
  // claims it. The walk goes down from "q0019" and stops at it.
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(12), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19), ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(9), QKey(12), false}}),
            ActiveMarks(kReverse));
  ASSERT_EQ(QKey(12), SeekForPrevLast(QKey(19)));
}

TEST_F(DBReverseHeadMarkTest, CascadeReachesExclusiveStart) {
  // A newer level's range tombstone moves a reverse seek to the tombstone's
  // start, which the seek then excludes. If that start equals the exclusive
  // start of an older level's mark, the mark is usable.
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  MakeReverseQueue();
  ASSERT_OK(Put(QKey(20), "v"));
  // The mark ("q0009", "q0020") goes into the memtable that becomes
  // immutable.
  ASSERT_EQ(QKey(9), SeekToLastBelow(QKey(20)));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             QKey(20), QKey(30)));
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(25)));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, ConversionEndsAtMarkUsableEnd) {
  // The first conversion uses the effective seek target as its exclusive
  // upper end. In this test the active memtable's reverse mark moves each
  // later seek, so each later conversion ends at that mark's usable end, the
  // live key where the scan before stopped. The scan did not read the keys
  // above it. The tombstone at the usable end stays a point tombstone, and
  // the converted ranges of one queue stay apart and do not nest.
  for (const bool seek_to_last : {false, true}) {
    SCOPED_TRACE(seek_to_last ? "SeekToLast" : "SeekForPrev");
    DestroyAndReopen(HeadMarkOptions());
    MakeReverseQueue();
    const std::string target = seek_to_last ? QKey(20) : QKey(19);
    auto scan = [&]() {
      return seek_to_last ? SeekToLastBelow(target) : SeekForPrevLast(target);
    };
    // No mark moved the first scan's seek, so the seek target is the
    // exclusive upper end of its conversion.
    const SequenceNumber s1 = db_->GetLatestSequenceNumber();
    ASSERT_EQ(QKey(9), scan());
    ASSERT_EQ(RangeDels({{QKey(10), target, s1}}), ActiveRangeDels());

    for (int i = 6; i < 10; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    const SequenceNumber s2 = db_->GetLatestSequenceNumber();
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(5), scan());
    ASSERT_EQ(1, tracker.reverse_uses);
    ASSERT_EQ(RangeDels({{QKey(6), QKey(9), s2}, {QKey(10), target, s1}}),
              ActiveRangeDels());

    for (int i = 2; i < 6; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    const SequenceNumber s3 = db_->GetLatestSequenceNumber();
    ASSERT_EQ(QKey(1), scan());
    ASSERT_EQ(RangeDels({{QKey(2), QKey(5), s3},
                         {QKey(6), QKey(9), s2},
                         {QKey(10), target, s1}}),
              ActiveRangeDels());
  }
}

TEST_F(DBReverseHeadMarkTest, ConversionEndsAtUsableEndWithUserRangeDeletion) {
  // A user range deletion starts below or at the mark's usable end "q0009".
  // Either way, the conversion ends at "q0009".
  for (const bool starts_at_usable_end : {false, true}) {
    SCOPED_TRACE(starts_at_usable_end ? "starts at q0009" : "starts below");
    DestroyAndReopen(HeadMarkOptions());
    MakeReverseQueue();
    const SequenceNumber s1 = db_->GetLatestSequenceNumber();
    ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
    const int del_start = starts_at_usable_end ? 9 : 8;
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               QKey(del_start), QKey(11)));
    const SequenceNumber d = db_->GetLatestSequenceNumber();
    // Delete the 4 keys below the range deletion, so the run is long enough.
    for (int i = del_start - 4; i < del_start; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    const SequenceNumber s2 = db_->GetLatestSequenceNumber();
    ASSERT_EQ(QKey(del_start - 5), SeekForPrevLast(QKey(19)));
    RangeDels expected;
    if (starts_at_usable_end) {
      // The conversion is [q0005, q0009).
      expected = {{QKey(5), QKey(9), s2},
                  {QKey(9), QKey(10), d},
                  {QKey(10), QKey(11), d},
                  {QKey(10), QKey(11), s1},
                  {QKey(11), QKey(19), s1}};
    } else {
      // The conversion is [q0004, q0009).
      expected = {{QKey(4), QKey(8), s2},  {QKey(8), QKey(9), s2},
                  {QKey(8), QKey(9), d},   {QKey(9), QKey(10), d},
                  {QKey(10), QKey(11), d}, {QKey(10), QKey(11), s1},
                  {QKey(11), QKey(19), s1}};
    }
    ASSERT_EQ(expected, ActiveRangeDels());
  }
}

TEST_F(DBReverseHeadMarkTest, ConversionAfterLoweredMark) {
  // A late put lowers the mark into the first scan's converted tombstone.
  // The next conversion ends at the mark's usable end "q0015", so it
  // overlaps the first scan's tombstone only in ["q0010", "q0015"). That is
  // correct: both ranges are deleted at their seqnos.
  DestroyAndReopen(HeadMarkOptions());
  MakeReverseQueue();
  const SequenceNumber s1 = db_->GetLatestSequenceNumber();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_OK(Put(QKey(15), "late"));
  ASSERT_EQ(QKey(15), SeekForPrevLast(QKey(19)));
  ASSERT_OK(Delete(QKey(15)));
  for (int i = 6; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const SequenceNumber s3 = db_->GetLatestSequenceNumber();
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(RangeDels({{QKey(6), QKey(10), s3},
                       {QKey(10), QKey(15), s3},
                       {QKey(10), QKey(15), s1},
                       {QKey(15), QKey(19), s1}}),
            ActiveRangeDels());
}

TEST_F(DBReverseHeadMarkTest, ConversionLimitAppliesOnlyInSeekDirection) {
  // An immutable memtable's reverse mark moves a SeekForPrev() down to q0030
  // in that memtable and the older levels. The active memtable holds the live
  // keys q0020 and q0040 and deletes q0025-q0035, from the largest down. The
  // seek lands at q0040. Prev() crosses the run, but the scan did not read
  // the older levels above q0030, so it converts only [q0025, q0030). Next()
  // switches direction, which seeks every level again from q0020, so the run
  // read forward converts all of [q0025, q0040). Its first tombstone q0025
  // has the scan's own seqno, so the range from Prev() does not cover it.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  ASSERT_OK(Put(QKey(30), "v"));
  for (int i = 41; i < 50; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 41; i < 50; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(30), SeekForPrevLast(QKey(49)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(49), QKey(30), QKey(30), false}}),
            ActiveMarks(kReverse));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(20), "v"));
  ASSERT_OK(Put(QKey(40), "v"));
  for (int i = 35; i >= 25; --i) {
    ASSERT_OK(Delete(QKey(i)));
  }

  HeadMarkTracker tracker;
  std::vector<std::pair<std::string, std::string>> ranges;
  SyncPoint::GetInstance()->SetCallBack(
      "MemTable::AddLogicallyRedundantRangeTombstone:AddRange", [&](void* arg) {
        const auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
        ranges.emplace_back(range->first.ToString(), range->second.ToString());
      });
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->SeekForPrev(QKey(49));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(40), iter->key().ToString());
  ASSERT_EQ(1, tracker.reverse_uses);
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(20), iter->key().ToString());
  std::vector<std::pair<std::string, std::string>> expected = {
      {QKey(25), QKey(30)}};
  ASSERT_EQ(expected, ranges);
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(QKey(40), iter->key().ToString());
  ASSERT_OK(iter->status());
  expected.emplace_back(QKey(25), QKey(40));
  ASSERT_EQ(expected, ranges);
}

TEST_F(DBReverseHeadMarkTest, ImmutableMemtableMarkEndsConversion) {
  // The mark that moves the seek is in an immutable memtable. It moved the
  // seek of that memtable and of the older levels down to its usable end
  // "q0009", so the scan did not read those levels above "q0009", and the
  // active memtable's conversion ends there too.
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 3;
  DestroyAndReopen(options);
  MakeReverseQueue();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             QKey(12), QKey(13)));
  const SequenceNumber d = db_->GetLatestSequenceNumber();
  for (int i = 6; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const SequenceNumber s2 = db_->GetLatestSequenceNumber();
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(1, tracker.reverse_uses);
  ASSERT_EQ(RangeDels({{QKey(6), QKey(9), s2}, {QKey(12), QKey(13), d}}),
            ActiveRangeDels());
}

TEST_F(DBReverseHeadMarkTest, RefusedPublishStillEndsConversionAtMark) {
  // While the scan seeks, a late put inside the claim lowers the mark that
  // moved the seek, so the scan's publish is refused. The scan's snapshot
  // does not see the put, and its conversion still ends at the usable end of
  // the mark that moved its seek.
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeReverseQueue();
  const SequenceNumber s1 = db_->GetLatestSequenceNumber();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  for (int i = 6; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const SequenceNumber s2 = db_->GetLatestSequenceNumber();
  bool put_done = false;
  std::vector<HeadMarkPublishResult> results;
  SyncPoint::GetInstance()->SetCallBack(
      "MergingIterator::SeekForPrevOverHeadMark", [&](void*) {
        if (!put_done) {
          put_done = true;
          EXPECT_OK(Put(QKey(18), "late"));
        }
      });
  SyncPoint::GetInstance()->SetCallBack(
      "DBIter::MaybePublishHeadMark:Result", [&](void* arg) {
        results.push_back(*static_cast<HeadMarkPublishResult*>(arg));
      });
  SyncPoint::GetInstance()->EnableProcessing();
  {
    // The callbacks use local variables, so this Defer turns them off even
    // when the assertion fails.
    Defer clear_callbacks([] {
      SyncPoint::GetInstance()->DisableProcessing();
      SyncPoint::GetInstance()->ClearAllCallBacks();
    });
    ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(19)));
  }
  ASSERT_TRUE(put_done);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{
          HeadMarkPublishResult::kRefusedChanged},
      results);
  // The reverse publish and the reverse refusal are counted.
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_REFUSED));
  ASSERT_EQ(RangeDels({{QKey(6), QKey(9), s2}, {QKey(10), QKey(19), s1}}),
            ActiveRangeDels());
  ASSERT_EQ(QKey(18), SeekForPrevLast(QKey(19)));
}

TEST_F(DBReverseHeadMarkTest, CompactionFilterSkipHidesKeyFromMarkedScan) {
  // This test documents a known limitation (see the Limits paragraph of
  // MemTableHeadMark). A compaction filter that returns kRemoveAndSkipUntil
  // drops the entries that it skips, also a point tombstone. An older value of
  // that key in a level below the compaction then becomes visible again, with
  // no new sequence number. Compaction does not clear the marks. A reverse mark
  // claims its seek key, which its converted range tombstone leaves out, so
  // Get() returns the key while a SeekForPrev() that uses the mark skips it.
  class SkipFilter : public CompactionFilter {
   public:
    Decision FilterV2(int /*level*/, const Slice& key, ValueType /*type*/,
                      const Slice& /*existing_value*/,
                      std::string* /*new_value*/,
                      std::string* skip_until) const override {
      if (enabled && key == "a0") {
        *skip_until = "c";
        return Decision::kRemoveAndSkipUntil;
      }
      return Decision::kKeep;
    }
    const char* Name() const override { return "SkipFilter"; }
    // MoveFilesToLevel() also compacts, so the filter skips only when the
    // test enables it.
    std::atomic<bool> enabled{false};
  };
  SkipFilter filter;
  Options options = HeadMarkOptions();
  options.min_tombstones_for_range_conversion = 2;
  options.compaction_filter = &filter;
  DestroyAndReopen(options);
  ASSERT_OK(Put("b", "old"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(3);
  ASSERT_OK(Put("a0", "input"));
  ASSERT_OK(Delete("b"));
  ASSERT_OK(Flush());
  MoveFilesToLevel(1);
  ASSERT_OK(Delete("a0"));
  ASSERT_OK(Put("0", "live"));
  {
    HeadMarkTracker tracker;
    ASSERT_EQ("0", SeekForPrevLast("b"));
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  // The mark claims ("0", "b"]; the converted range ["a0", "b") leaves out b.
  ASSERT_EQ(std::vector<HeadMarkView>({{"b", "0", "0", false}}),
            ActiveMarks(kReverse));
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1, meta.levels[1].files.size());
  filter.enabled = true;
  ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                              {meta.levels[1].files[0].name}, 2));
  ASSERT_EQ(0, NumTableFilesAtLevel(1));
  ASSERT_EQ(1, NumTableFilesAtLevel(3));
  ASSERT_EQ("old", Get("b"));
  // The limitation: the mark still skips b.
  HeadMarkTracker tracker;
  ASSERT_EQ("0", SeekForPrevLast("b"));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, HeadMarksOffNeitherPublishesNorUsesMarks) {
  // range_conversion_head_marks gates reverse marks as it gates forward
  // marks, and the head mark tickers count reverse scans.
  Options options = HeadMarkOptions();
  options.statistics = CreateDBStatistics();
  {
    // Off when the memtable is created: the memtable keeps no marks, and the
    // conversion still inserts its range tombstone.
    options.range_conversion_head_marks = false;
    DestroyAndReopen(options);
    MakeReverseQueue();
    HeadMarkTracker tracker;
    ASSERT_FALSE(ActiveMemHeadMarksEnabled());
    ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
    ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
    ASSERT_TRUE(tracker.results.empty());
    ASSERT_EQ(0, tracker.reverse_uses);
    ASSERT_TRUE(ActiveMarks(kReverse).empty());
    ASSERT_EQ(1,
              TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
    ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
    ASSERT_EQ(0, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));
  }

  // On when the memtable is created, then off: a new iterator neither uses
  // the reverse mark that the memtable still holds nor publishes one.
  options.range_conversion_head_marks = true;
  DestroyAndReopen(options);
  MakeReverseQueue();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));
  ASSERT_OK(db_->SetOptions({{"range_conversion_head_marks", "false"}}));
  ASSERT_TRUE(ActiveMemHeadMarksEnabled());
  for (int i = 6; i < 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const uint64_t inserted =
      TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED);
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(5), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(0, tracker.reverse_uses);
  ASSERT_TRUE(tracker.results.empty());
  ASSERT_EQ(inserted + 1,
            TestGetTickerCount(options, READ_PATH_RANGE_TOMBSTONES_INSERTED));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(9), QKey(9), false}}),
            ActiveMarks(kReverse));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARKS_PUBLISHED));
  ASSERT_EQ(1, TestGetTickerCount(options, READ_PATH_HEAD_MARK_SEEKS));
}

TEST_F(DBReverseHeadMarkTest, ExtensionPassesAbandonedClaim) {
  // The extension of a reverse mark passes an abandoned claim, which it
  // drops, and stops at the next live claim.
  DestroyAndReopen(HeadMarkOptions());
  MakeQueue(/*n=*/100, /*deleted=*/0);
  for (int i = 70; i < 100; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(69), SeekForPrevLast("q1"));
  // A second queue below: the live claim ("q0020", "q0030"].
  for (int i = 21; i <= 30; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(20), SeekForPrevLast(QKey(30)));
  // A reader at an old snapshot claims ("q0063", "q0069"], but its walk
  // stops at a newer put of q0069, so it abandons the claim.
  for (int i = 64; i < 70; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  const Snapshot* snap = db_->GetSnapshot();
  ASSERT_OK(Put(QKey(69), "late"));
  ReadOptions ro;
  ro.snapshot = snap;
  ASSERT_EQ(QKey(63), SeekForPrevLast(QKey(69), ro));
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(69), QKey(69), false},
                                       {QKey(69), QKey(63), QKey(69), false},
                                       {QKey(30), QKey(20), QKey(20), false}}),
            ActiveMarks(kReverse));

  // The consumer deletes q0069 again and q0031 to q0063. The scan sent by
  // the mark at "q1" extends it over the abandoned claim, which it drops, and
  // stops at the start of the live claim.
  ASSERT_OK(Delete(QKey(69)));
  for (int i = 31; i < 64; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(20), SeekForPrevLast("q1"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(30), QKey(30), false},
                                       {QKey(30), QKey(20), QKey(20), false}}),
            ActiveMarks(kReverse));
  tracker.Reset();
  ASSERT_EQ(QKey(20), SeekForPrevLast("q1"));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, ConversionDoesNotCoverKeysThatAMarkSkipped) {
  // The reverse form of the DBHeadMarkTest test of the same name. A reverse
  // mark of an immutable memtable moves the seek of that memtable and of the
  // older levels down to its usable end, while the active memtable is sought
  // at the target. A run that starts at a tombstone of the active memtable
  // inside the mark's usable range must not convert over the keys that only
  // the mark skipped. A conversion over the skipped key q0015 would delete a
  // key that Get() returns.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeReverseWrongMark(&filter));

  // After a memtable switch, the mark is in an immutable memtable. The
  // active memtable gets a deleted q0027 and deletes of q0010 to q0008. The
  // next scan starts its run at q0027, but the mark moved the older levels to
  // q0010, so the conversion must end at q0010.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(27), "late"));
  ASSERT_OK(Delete(QKey(27)));
  for (int i = 8; i <= 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(7), SeekForPrevLast("q1"));
    ASSERT_EQ(1, tracker.reverse_uses);
  }
  ASSERT_EQ("old", Get(QKey(15)));
  ASSERT_OK(Flush());
  Reopen(options);
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBReverseHeadMarkTest, NewClaimDoesNotCoverKeysThatAnOlderMarkSkipped) {
  // The reverse form of the DBHeadMarkTest test of the same name. A reverse
  // mark of an immutable memtable moves a seek, and the scan then publishes a
  // new claim into the active memtable. The scan did not read the keys that
  // the older mark skipped, so the new claim must start at that mark's usable
  // end. Otherwise the wrong mark (here q0015, see MakeReverseWrongMark())
  // would live on in the new claim after its memtable is flushed.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeReverseWrongMark(&filter));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the wrong mark. A task that blocks the only
  // flush thread keeps that memtable readable until the scan has published.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));

  // The new active memtable gets a deleted q0027 and deletes of q0010 to
  // q0008, a run of 4 tombstones. The older mark moves the seek to q0010.
  ASSERT_OK(Put(QKey(27), "late"));
  ASSERT_OK(Delete(QKey(27)));
  for (int i = 8; i <= 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(7), SeekForPrevLast("q1"));
    ASSERT_EQ(1, tracker.reverse_uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  // The claim is ("q0007", "q0010"]: it includes the usable end q0010, which
  // the seek read in every level.
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(7), QKey(7), false}}),
            ActiveMarks(kReverse));

  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  // Only the new claim is left, and it does not cover q0015.
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBReverseHeadMarkTest,
       ExtensionAtMergedKeyDoesNotCoverKeysThatAnOlderMarkSkipped) {
  // The reverse form of the DBHeadMarkTest test of the same name. A reverse
  // mark of an immutable memtable moves a seek from "q1" to q0010, and the
  // merged position q0010 is in the active memtable's claim
  // ("q0006", "q0010"], so that claim moves the seek on to q0006. The scan
  // extends that claim. Neither the extension nor the conversion may cover
  // the keys that the older mark skipped (here q0015, see
  // MakeReverseWrongMark()).
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeReverseWrongMark(&filter));

  // See the forward test.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  Defer wake_up([&]() {
    blocker.WakeUp();
    blocker.WaitUntilDone();
  });

  // The new active memtable gets the live keys q0000 to q0006 and deletes of
  // q0010 to q0007. The older mark moves the seek to q0010, and the scan
  // publishes the new claim ("q0006", "q0010"].
  for (int i = 0; i <= 6; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 7; i <= 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(6), SeekForPrevLast("q1"));
    ASSERT_EQ(1, tracker.reverse_uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(6), QKey(6), false}}),
            ActiveMarks(kReverse));

  // After deletes of q0006 to q0003, both marks move the next seek, and the
  // scan extends the active memtable's claim, which keeps its start q0010.
  for (int i = 3; i <= 6; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  {
    HeadMarkTracker tracker;
    ASSERT_EQ(QKey(2), SeekForPrevLast("q1"));
    ASSERT_EQ(2, tracker.reverse_uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
        tracker.results);
  }
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(10), QKey(2), QKey(2), false}}),
            ActiveMarks(kReverse));

  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  // Neither the claim nor a converted range tombstone covers q0015.
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBReverseHeadMarkTest,
       ExtendedClaimDoesNotCoverKeysThatAnOlderMarkSkipped) {
  // A reverse mark of an immutable memtable can move a seek after a mark E of
  // the active memtable moved it first. The scan then extends a mark A of the
  // active memtable only if A is usable at the immutable mark's usable end U,
  // and its conversion ends at A's usable end. It must not extend E: the keys
  // between E's usable end and U were skipped only by the immutable mark, so
  // the scan did not read them. In this example the immutable mark is the
  // wrong mark ("q0010", "q1"] of MakeReverseWrongMark(), so U is q0010, and
  // it skips the live key q0015. E is ("q0020", "r"], and A is ("q0007",
  // "q0010"]. If the scan used E, its conversion would delete q0015, and the
  // extended E would skip q0015 after the immutable memtable is flushed.
  HeadMarkSkipFilter filter;
  const Options options = WrongMarkOptions(&filter);
  DestroyAndReopen(options);
  ASSERT_NO_FATAL_FAILURE(MakeReverseWrongMark(&filter));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the wrong mark. A task that blocks the only
  // flush thread keeps that memtable readable until the scans are done.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));

  // A: the immutable mark moves a scan from "q1" to q0010, and the scan
  // claims ("q0007", "q0010"], as in the test above.
  ASSERT_OK(Put(QKey(27), "late"));
  ASSERT_OK(Delete(QKey(27)));
  for (int i = 8; i <= 10; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(7), SeekForPrevLast("q1"));
  ASSERT_EQ(1, tracker.reverse_uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);

  // E: the immutable mark starts at "q1", so it does not move a scan from
  // "r" at the seek key. The active memtable deletes "q2" to "q5", so the
  // merged position after that seek is "q5", which the immutable mark does
  // not contain either. That scan reads every level and stops at the live key
  // q0020 of the active memtable. It claims ("q0020", "r"].
  for (const char* key : {"q2", "q3", "q4", "q5"}) {
    ASSERT_OK(Put(key, "v"));
    ASSERT_OK(Delete(key));
  }
  ASSERT_OK(Put(QKey(20), "v"));
  tracker.Reset();
  ASSERT_EQ(QKey(20), SeekForPrevLast("r"));
  ASSERT_EQ(0, tracker.reverse_uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"r", QKey(20), QKey(20), false},
                                       {QKey(10), QKey(7), QKey(7), false}}),
            ActiveMarks(kReverse));

  // The active memtable deletes q0020 to q0017. The next scan from "q1" is
  // moved by E to q0020, and then by the immutable mark to q0010. The scan
  // did not read the keys that the immutable mark skipped, so its claim and
  // its conversion start at q0010, not at q0020. A is usable at q0010, so the
  // scan picks A as the mark to extend. A does not move the seek at the
  // merged position, because that position is the delete of q0020 in the
  // active memtable, which A does not contain. A already reaches the stop key
  // q0007, so the publish returns kNothingToExtend, A does not grow, and the
  // conversion adds no new range.
  for (int i = 17; i <= 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  tracker.Reset();
  ASSERT_EQ(QKey(7), SeekForPrevLast("q1"));
  // The wrong mark still skips q0015 in a seek while its memtable is
  // readable, so Get() checks q0015 here. The two ranges are the conversions
  // of the scans that claimed A and E.
  ASSERT_EQ("old", Get(QKey(15)));
  ASSERT_EQ(RangeDels({{QKey(8), QKey(10), 28}, {QKey(24), "r", 37}}),
            ActiveRangeDels());
  ASSERT_EQ(2, tracker.reverse_uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{
          HeadMarkPublishResult::kNothingToExtend},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"r", QKey(20), QKey(20), false},
                                       {QKey(10), QKey(7), QKey(7), false}}),
            ActiveMarks(kReverse));

  // After the flush, no mark skips q0015.
  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ("old", Get(QKey(15)));
}

TEST_F(DBReverseHeadMarkTest, ScanMovedByTwoMarksPublishesNewClaim) {
  // A reverse mark of the active memtable moves the seek to q0034, and then a
  // reverse mark of the immutable memtable moves it to q0019. The scan did
  // not read q0020 to q0033 in the immutable memtable and the older levels,
  // so it must not extend the active memtable's mark over them. It publishes
  // a new claim that starts at q0019.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  for (int i = 0; i < 40; ++i) {
    ASSERT_OK(Put(QKey(i), "v"));
  }
  for (int i = 20; i <= 34; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(19), SeekForPrevLast(QKey(34)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(34), QKey(19), QKey(19), false}}),
            ActiveMarks(kReverse));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  // The new memtable gets the mark ("q0034", "q1"], which ends at a late put.
  for (int i = 35; i < 40; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_OK(Put(QKey(34), "late"));
  ASSERT_EQ(QKey(34), SeekForPrevLast("q1"));
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(34), QKey(34), false}}),
            ActiveMarks(kReverse));

  // The run after the two marks is q0034 and q0019 to q0016.
  ASSERT_OK(Delete(QKey(34)));
  for (int i = 16; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ(2, tracker.reverse_uses);
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(34), QKey(34), false},
                                       {QKey(19), QKey(15), QKey(15), false}}),
            ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, ClaimFromQueueEndReplacesClaimInsideIt) {
  // An immutable memtable's reverse mark ("q0029", "q1"] moves a seek, so the
  // scan publishes ("q0019", "q0029"] into the active memtable. After the
  // immutable memtable is flushed, a seek from "q1" no longer skips anything.
  // Its claim ("q0015", "q1"] holds the claim ("q0019", "q0029"], and it must
  // replace it, or the queue end would get no mark until the active memtable
  // is flushed.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/40, /*deleted=*/0);
  for (int i = 30; i < 40; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(29), SeekForPrevLast("q1"));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the mark. A task that blocks the only flush
  // thread keeps that memtable readable until the scan has published.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  for (int i = 20; i < 30; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(19), SeekForPrevLast("q1"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(29), QKey(19), QKey(19), false}}),
            ActiveMarks(kReverse));
  blocker.WakeUp();
  blocker.WaitUntilDone();
  ASSERT_OK(dbfull()->TEST_WaitForFlushMemTable());

  // Both scans converted their runs, so the next scan counts only the point
  // tombstone of q0029, which the second conversion left out (see
  // ConversionEndsAtMarkUsableEnd), and the deletes of q0019 to q0016.
  for (int i = 16; i < 20; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ(
      std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kPublished},
      tracker.results);
  ASSERT_EQ(std::vector<HeadMarkView>({{"q1", QKey(15), QKey(15), false}}),
            ActiveMarks(kReverse));
  tracker.Reset();
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, ImmutableMarkThenActiveMarkMovesSeek) {
  // The reverse form of DBHeadMarkTest.ImmutableMarkThenActiveMarkMovesSeek.
  // While an immutable memtable's reverse mark moves a seek from "q1" to
  // q0049, the active memtable's reverse mark starts at q0049, so it does not
  // contain "q1". After the seek, the merged position is in the active
  // memtable's mark, so the active memtable and the older levels seek again
  // to that mark's usable end.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  DestroyAndReopen(options);
  MakeQueue(/*n=*/60, /*deleted=*/0);
  for (int i = 50; i < 60; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(49), SeekForPrevLast("q1"));

  // The switch leaves the new active memtable empty, so the flush below
  // takes only the memtable with the mark ("q0049", "q1"]. A task that blocks
  // the only flush thread keeps that memtable readable during the scans.
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  env_->SetBackgroundThreads(1, Env::HIGH);
  test::SleepingBackgroundTask blocker;
  env_->Schedule(&test::SleepingBackgroundTask::DoSleepTask, &blocker,
                 Env::Priority::HIGH);
  blocker.WaitUntilSleeping();
  FlushOptions flush_options;
  flush_options.wait = false;
  ASSERT_OK(db_->Flush(flush_options));
  Defer wake_up([&]() {
    blocker.WakeUp();
    blocker.WaitUntilDone();
  });

  // The first batch of deletes gets the new claim ("q0039", "q0049"].
  for (int i = 40; i < 50; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(39), SeekForPrevLast("q1"));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(49), QKey(39), QKey(39), false}}),
            ActiveMarks(kReverse));

  // Each later batch of 10 deletes extends that claim. The scan steps over
  // only the 10 new point tombstones.
  SetPerfLevel(kEnableCount);
  Defer perf_off([]() { SetPerfLevel(kDisable); });
  for (int batch = 2; batch <= 4; ++batch) {
    SCOPED_TRACE("batch " + std::to_string(batch));
    const int low = 50 - batch * 10;
    for (int i = low; i < low + 10; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    HeadMarkTracker tracker;
    get_perf_context()->Reset();
    ASSERT_EQ(QKey(low - 1), SeekForPrevLast("q1"));
    ASSERT_EQ(10, get_perf_context()->internal_delete_skipped_count);
    ASSERT_EQ(2, tracker.reverse_uses);
    ASSERT_EQ(
        std::vector<HeadMarkPublishResult>{HeadMarkPublishResult::kExtended},
        tracker.results);
    ASSERT_EQ(std::vector<HeadMarkView>(
                  {{QKey(49), QKey(low - 1), QKey(low - 1), false}}),
              ActiveMarks(kReverse));
  }
}

TEST_F(DBReverseHeadMarkTest, ImmutableMarkConversionsDoNotNest) {
  // Background: in a queue consumed from the largest key, a reverse mark of an
  // immutable memtable moves every SeekForPrev() from the queue end, until
  // that memtable is flushed. The first scan publishes a claim of the active
  // memtable at the usable end of that mark, and each later scan extends it.
  // Its conversion ends at the usable end of that claim (see
  // DBIter::SeekInnerIterWithHeadMarks()). So
  // each scan adds one range below the range of the scan before, and no
  // fragment collects the seqnos of the earlier scans.
  Options options = HeadMarkOptions();
  // Keep the memtable with the mark in memory after the switch below: one
  // immutable memtable is fewer than min_write_buffer_number_to_merge, so it
  // is not flushed.
  options.max_write_buffer_number = 4;
  options.min_write_buffer_number_to_merge = 2;
  options.statistics = CreateDBStatistics();
  DestroyAndReopen(options);
  MakeQueue(/*n=*/300, /*deleted=*/0);
  for (int i = 290; i < 300; ++i) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(289), SeekForPrevLast("q1"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_TRUE(ActiveMarks(kReverse).empty());
  const uint64_t inserted_before =
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED);

  // Each round deletes the 4 largest live items, which is
  // min_tombstones_for_range_conversion, and scans from the queue end. For
  // example, the first round deletes q0289 to q0286. Its scan claims
  // ("q0285", "q0289"] and converts ["q0286", "q0289"). The second round
  // deletes q0285 to q0282, extends the claim to ("q0281", "q0289"] and
  // converts ["q0282", "q0285").
  constexpr int kRounds = 50;
  HeadMarkTracker tracker;
  for (int round = 0; round < kRounds; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    const int top = 289 - 4 * round;
    for (int i = top - 3; i <= top; ++i) {
      ASSERT_OK(Delete(QKey(i)));
    }
    ASSERT_EQ(QKey(top - 4), SeekForPrevLast("q1"));
  }
  std::string num_imm;
  ASSERT_TRUE(db_->GetProperty("rocksdb.num-immutable-mem-table", &num_imm));
  ASSERT_EQ("1", num_imm);
  // Every scan converted one range, and the ranges do not overlap: there is
  // one fragment per scan, each with one seqno.
  ASSERT_EQ(
      static_cast<uint64_t>(kRounds),
      options.statistics->getTickerCount(READ_PATH_RANGE_TOMBSTONES_INSERTED) -
          inserted_before);
  const RangeDels dels = ActiveRangeDels();
  ASSERT_EQ(static_cast<size_t>(kRounds), dels.size());
  ASSERT_NO_FATAL_FAILURE(AssertOneSeqnoPerFragment());
  ASSERT_EQ(QKey(90), std::get<0>(dels.front()));
  ASSERT_EQ(QKey(289), std::get<1>(dels.back()));
  // The immutable mark moved every scan. From the second scan on, the claim
  // of the active memtable also moved it, at the merged position.
  ASSERT_EQ(2 * kRounds - 1, tracker.reverse_uses);
  // The first scan published the claim, and every later scan extended it.
  ASSERT_EQ(HeadMarkPublishResult::kPublished, tracker.results.front());
  ASSERT_EQ(std::vector<HeadMarkPublishResult>(
                kRounds - 1, HeadMarkPublishResult::kExtended),
            std::vector<HeadMarkPublishResult>(tracker.results.begin() + 1,
                                               tracker.results.end()));
  ASSERT_EQ(std::vector<HeadMarkView>(
                {{QKey(289), QKey(89), QKey(89), false, false}}),
            ActiveMarks(kReverse));
}

TEST_F(DBReverseHeadMarkTest, RandomReverseQueueConversionsDoNotNest) {
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  int claim_extensions = 0;
  CheckRandomReverseQueueConversionsDoNotNest(seed, &claim_extensions);
}

TEST_F(DBReverseHeadMarkTest, ReverseQueueConversionsDoNotNestFixedSeeds) {
  // With these seeds, some reverse seeks are moved last by a mark of an
  // immutable memtable, not by a claim of the active memtable at the merged
  // position. DBIter::SeekInnerIterWithHeadMarks() then extends the active
  // memtable's claim at that mark's usable end. Without that step, a fragment
  // of the active memtable gets the seqnos of two scans for each of these
  // seeds. The randomized test above reaches this case only with some seeds.
  for (const uint32_t seed : {3u, 5u, 14u}) {
    SCOPED_TRACE("seed=" + std::to_string(seed));
    int claim_extensions = 0;
    CheckRandomReverseQueueConversionsDoNotNest(seed, &claim_extensions);
    ASSERT_GT(claim_extensions, 0);
  }
}

TEST_F(DBReverseHeadMarkTest, MergedKeyLookupDoesNotMoveOlderLevelsBack) {
  // The reverse form of the forward test of the same name. The merged
  // position is a range tombstone end of the immutable memtable that lies
  // after the levels' seek keys. The operations come from a failing seed of
  // RandomReverseQueueMatchesModel, reduced to the ones that the failure
  // needs.
  Options options = HeadMarkOptions();
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  // Immutable memtable: the scans convert the point tombstones and make two
  // claims, ("r", q9999) and [q9999, ...). The late put of q9999 lowers the
  // first one, and the late puts of q9737 and q9951 lower the second one to
  // [q9999, q9951).
  for (int i : {9491, 9999, 9490, 9489}) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ("", SeekToLastBelow("r"));
  ASSERT_OK(Put(QKey(9999), "late"));
  ASSERT_OK(Delete(QKey(9999)));
  ASSERT_OK(Delete(QKey(9252)));
  ASSERT_OK(Delete(QKey(9237)));
  ASSERT_EQ("", SeekForPrevLast(QKey(9999)));
  ASSERT_OK(Put(QKey(9737), "late"));
  ASSERT_OK(Put(QKey(9951), "late"));
  ASSERT_EQ(std::vector<HeadMarkView>(
                {{"r", QKey(9999), QKey(9999), true, true},
                 {QKey(9999), QKey(9951), QKey(9951), true, false}}),
            ActiveMarks(HeadMarkDirection::kReverse));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  // Active memtable: q9951 and two keys above it are deleted. A scan claims
  // [q9999, q9737).
  for (int i : {9991, 9964, 9951}) {
    ASSERT_OK(Delete(QKey(i)));
  }
  ASSERT_EQ(QKey(9737), SeekToLastBelow("r"));
  ASSERT_EQ(std::vector<HeadMarkView>(
                {{QKey(9999), QKey(9737), QKey(9737), false, false}}),
            ActiveMarks(HeadMarkDirection::kReverse));

  // The active memtable's mark moves every level to q9737. A converted
  // range of the immutable memtable ends at q9999, so the seek adds its end to
  // the heap, and q9999 becomes the merged position. The immutable memtable's
  // mark contains q9999. Seeking that memtable back to the mark's usable end
  // q9951 would show the late put of q9951, whose deletion the active memtable
  // has already skipped.
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(9737), SeekForPrevLast(QKey(9999)));
  ASSERT_GT(tracker.reverse_uses, 0);
  ASSERT_EQ("NOT_FOUND", Get(QKey(9951)));
}

TEST_F(DBReverseHeadMarkTest, MergedKeyLookupKeepsNewerLevels) {
  // A mark found at the merged position claims deletion only for its own
  // level and the older levels. So the lookup re-seeks from the mark's level,
  // and a newer level keeps its position. In this test the immutable memtable
  // has the mark ("q0009", "q0019"], and the active memtable, a newer level,
  // has a live q0015 inside that claim.
  Options options = HeadMarkOptions();
  // Keep the first memtable in memory after the switch below.
  options.max_write_buffer_number = 4;
  DestroyAndReopen(options);
  MakeReverseQueue();
  ASSERT_EQ(QKey(9), SeekForPrevLast(QKey(19)));
  ASSERT_EQ(std::vector<HeadMarkView>({{QKey(19), QKey(9), QKey(9), false}}),
            ActiveMarks(kReverse));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(QKey(15), "new"));

  // The mark does not contain the seek target "q1", so the seek moves no
  // level. The active memtable stops at q0015. The immutable memtable stops
  // above it, at the delete of q0019, which the converted range tombstone
  // [q0010, q0019) does not cover. The merged position q0019 is in the
  // immutable memtable's mark, so only that memtable seeks to q0009.
  // Re-seeking the active memtable too would skip q0015.
  HeadMarkTracker tracker;
  ASSERT_EQ(QKey(15), SeekForPrevLast("q1"));
  ASSERT_EQ(1, tracker.reverse_uses);
}

TEST_F(DBReverseHeadMarkTest, RandomReverseQueueMatchesModel) {
  // A consumer deletes the largest live items, a producer adds items below
  // them, and late items arrive above them. Scans use SeekForPrev() or
  // SeekToLast() with an upper bound, and must return the largest live item.
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  Options options = HeadMarkOptions();
  // See RandomQueueMatchesModel.
  options.max_write_buffer_number = 64;
  options.disable_auto_compactions = false;
  DestroyAndReopen(options);

  std::set<int> live;
  // Items are added downward from 9999.
  int next = 9999;
  HeadMarkTracker tracker;
  for (int step = 0; step < 20000; ++step) {
    const uint32_t op = rnd.Uniform(100);
    if (op < 40) {
      if (next >= 0) {
        ASSERT_OK(Put(QKey(next), "v"));
        live.insert(next--);
      }
    } else if (op < 75) {
      if (!live.empty()) {
        ASSERT_OK(Delete(QKey(*live.rbegin())));
        live.erase(std::prev(live.end()));
      }
    } else if (op < 80) {
      // A late item inside the dead top. One in four lands on "q9999", the
      // excluded start of the marks that SeekToLastBelow("q9999") makes.
      const int top = live.empty() ? next : *live.rbegin();
      if (top < 9999) {
        const int k = rnd.OneIn(4)
                          ? 9999
                          : top + 1 + static_cast<int>(rnd.Uniform(9999 - top));
        ASSERT_OK(Put(QKey(k), "late"));
        live.insert(k);
      }
    } else if (op < 81) {
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    } else if (op < 82) {
      ASSERT_OK(Flush());
    } else {
      const std::string expected = live.empty() ? "" : QKey(*live.rbegin());
      if (op < 91) {
        ASSERT_EQ(expected, SeekForPrevLast(QKey(9999)));
      } else if (op < 95) {
        // The upper bound "q9999" makes a mark whose start "q9999" is
        // excluded, and items can be written at "q9999". The inclusive
        // SeekForPrev("q9999") above must not use such a mark to skip a live
        // "q9999".
        auto below = live.lower_bound(9999);
        const std::string expected_below =
            below == live.begin() ? "" : QKey(*std::prev(below));
        ASSERT_EQ(expected_below, SeekToLastBelow(QKey(9999)));
      } else {
        ASSERT_EQ(expected, SeekToLastBelow("r"));
      }
    }
  }
  ASSERT_GT(tracker.reverse_uses, 0);
  ASSERT_FALSE(tracker.results.empty());
}

// Tests for read-path range tombstone conversion over the point keys that
// MergingIterator drops because a range tombstone from the same sorted run
// covers them ("dropped keys"). DBIter adds these keys to the current
// conversion run, so that a converted tombstone in the mutable memtable can
// cover them from a newer sorted run.
class DBRangeDelDroppedKeyConversionTest : public DBRangeDelTest {
 protected:
  void SetUp() override {
    DBRangeDelTest::SetUp();
    SyncPoint::GetInstance()->SetCallBack(
        "MemTable::AddLogicallyRedundantRangeTombstone:AddRange",
        [this](void* arg) {
          auto* range = static_cast<std::pair<Slice, Slice>*>(arg);
          attempted_ranges_.emplace_back(range->first.ToString(),
                                         range->second.ToString());
        });
    SyncPoint::GetInstance()->SetCallBack(
        "DBIter::AddDroppedCountToRun", [this](void* arg) {
          dropped_keys_added_ += *static_cast<uint64_t*>(arg);
        });
    SyncPoint::GetInstance()->EnableProcessing();
  }

  void TearDown() override {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    DBRangeDelTest::TearDown();
  }

  // Options that keep immutable memtables in memory: no flush is picked until
  // 10 immutable memtables exist, and every test switches fewer than that.
  Options ConversionOptions(uint32_t threshold) {
    Options options = CurrentOptions();
    options.min_tombstones_for_range_conversion = threshold;
    options.max_write_buffer_number = 12;
    options.min_write_buffer_number_to_merge = 10;
    options.disable_auto_compactions = true;
    options.statistics = CreateDBStatistics();
    return options;
  }

  // Reopens the DB with `options` and clears the recorded test state.
  void Reset(const Options& options) {
    DestroyAndReopen(options);
    attempted_ranges_.clear();
    dropped_keys_added_ = 0;
  }

  // Keys "k0000", "k0001", ...: the fixed 3-byte prefixes are "k00", "k01",
  // and so on.
  static std::string ConvKey(int i) {
    char buf[16];
    snprintf(buf, sizeof(buf), "k%04d", i);
    return buf;
  }

  // Scans forward from `start` and returns the user keys and values. Tests
  // start at "" rather than at the first key: a run never starts at a dropped
  // key equal to the seek target, because DBIter compares a dropped start key
  // with saved_key_, which Seek() sets to the target.
  std::vector<std::pair<std::string, std::string>> ScanAll(
      const std::string& start, const ReadOptions& ro) {
    std::vector<std::pair<std::string, std::string>> out;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    for (iter->Seek(start); iter->Valid(); iter->Next()) {
      out.emplace_back(iter->key().ToString(), iter->value().ToString());
    }
    EXPECT_OK(iter->status());
    return out;
  }

  // Scans forward from SeekToFirst(). Without iterate_lower_bound,
  // SeekToFirst() never uses or publishes a head mark (see MemTableHeadMark in
  // db/memtable.h), so a test can measure the steps of a scan without a mark
  // moving its seek.
  std::vector<std::pair<std::string, std::string>> ScanFromFirst() {
    std::vector<std::pair<std::string, std::string>> out;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      out.emplace_back(iter->key().ToString(), iter->value().ToString());
    }
    EXPECT_OK(iter->status());
    return out;
  }

  // Writes Put and then Delete for ids [first, last) into the mutable
  // memtable.
  void PutThenDelete(int first, int last) {
    for (int i = first; i < last; ++i) {
      ASSERT_OK(Put(ConvKey(i), "v" + std::to_string(i)));
    }
    for (int i = first; i < last; ++i) {
      ASSERT_OK(Delete(ConvKey(i)));
    }
  }

  // Puts ids [first, last), then DeleteRange [ConvKey(first),
  // ConvKey(range_end)) over them.
  void PutThenDeleteRange(int first, int last, int range_end) {
    for (int i = first; i < last; ++i) {
      ASSERT_OK(Put(ConvKey(i), "v"));
    }
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               ConvKey(first), ConvKey(range_end)));
  }

  // Moves one iterator with a random mix of Seek(), SeekForPrev(),
  // SeekToFirst(), SeekToLast(), Next() and Prev(), so that the direction
  // often switches. Checks every position against `expected`.
  //
  // Half of the walks use prefix_same_as_start (the DB must have a 3-byte
  // fixed prefix extractor). Seek() and SeekForPrev() then fix the prefix of
  // their target, and the iterator is invalid at any key outside that prefix,
  // in both directions. These walks skip SeekToFirst() and SeekToLast(): they
  // have no target, so they take the prefix of the key that they find. The
  // total order walks test them.
  void RandomWalk(ReadOptions ro,
                  const std::map<std::string, std::string>& expected,
                  Random* rnd) {
    const bool prefix_mode = rnd->OneIn(2);
    ro.total_order_seek = !prefix_mode;
    ro.prefix_same_as_start = prefix_mode;
    const std::vector<std::pair<std::string, std::string>> all(expected.begin(),
                                                               expected.end());
    const int n = static_cast<int>(all.size());
    std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
    // The index in `all` of the expected position. The iterator must be
    // invalid when in_range(pos) is false.
    int pos = -1;
    // The prefix of the last Seek() or SeekForPrev() target.
    std::string prefix;
    // True if `p` is in [0, n) and, in a prefix walk, all[p] has `prefix`.
    auto in_range = [&](int p) {
      return p >= 0 && p < n &&
             (!prefix_mode || all[p].first.compare(0, 3, prefix) == 0);
    };
    for (int step = 0; step < 20; ++step) {
      const bool valid = in_range(pos);
      const uint32_t action =
          prefix_mode ? 2 + rnd->Uniform(4) : rnd->Uniform(6);
      const std::string target = ConvKey(static_cast<int>(rnd->Uniform(300)));
      if (action == 0) {
        iter->SeekToFirst();
        pos = 0;
      } else if (action == 1) {
        iter->SeekToLast();
        pos = n - 1;
      } else if (action == 2) {
        prefix = target.substr(0, 3);
        iter->Seek(target);
        pos = static_cast<int>(
            std::lower_bound(all.begin(), all.end(),
                             std::make_pair(target, std::string())) -
            all.begin());
      } else if (action == 3 || !valid) {
        prefix = target.substr(0, 3);
        iter->SeekForPrev(target);
        pos = static_cast<int>(
                  std::upper_bound(all.begin(), all.end(), target,
                                   [](const std::string& t, const auto& kv) {
                                     return t < kv.first;
                                   }) -
                  all.begin()) -
              1;
      } else if (action == 4) {
        iter->Next();
        ++pos;
      } else {
        iter->Prev();
        --pos;
      }
      ASSERT_OK(iter->status());
      if (!in_range(pos)) {
        ASSERT_FALSE(iter->Valid()) << "step=" << step;
      } else {
        ASSERT_TRUE(iter->Valid()) << "step=" << step;
        ASSERT_EQ(iter->key().ToString(), all[pos].first) << "step=" << step;
        ASSERT_EQ(iter->value().ToString(), all[pos].second) << "step=" << step;
      }
    }
  }

  // Returns true if no attempted converted tombstone covers user key `key`.
  bool NoRangeCovers(const std::string& key) const {
    for (const auto& range : attempted_ranges_) {
      if (range.first <= key && key < range.second) {
        return false;
      }
    }
    return true;
  }

  static uint64_t Inserted(const Options& options) {
    return options.statistics->getTickerCount(
        READ_PATH_RANGE_TOMBSTONES_INSERTED);
  }

  static uint64_t Discarded(const Options& options) {
    return options.statistics->getTickerCount(
        READ_PATH_RANGE_TOMBSTONES_DISCARDED);
  }

  // [start, end) of every converted tombstone that reached the memtable
  // insert, in order.
  std::vector<std::pair<std::string, std::string>> attempted_ranges_;
  // The sum of dropped keys that DBIter added to conversion runs.
  uint64_t dropped_keys_added_ = 0;
};

// Worked example with made-up ids: immutable memtable M1 holds Put and Delete
// of ids 0..199 and a converted tombstone over them. The mutable memtable M2
// holds Put and Delete of ids 200..299. Live key k0500 ends every run. The
// scan over M2 counts the dropped M1 entries, so the conversion in M2 starts
// at k0000, and later scans skip M1's entries with a cascading seek. The loop
// pass with threshold 0 (conversion disabled) is the baseline that steps over
// every entry.
//
// The scans keep head marks out of the way. The first scan seeks to "k", so
// the mark that it publishes in M1 starts at "k", and the second scan's
// Seek("") is not inside it. The third scan uses SeekToFirst(), which uses no
// mark. HeadMarkSeekThenDroppedKeys covers a scan that a mark moved.
TEST_F(DBRangeDelDroppedKeyConversionTest, ImmutableMemtable) {
  SetPerfLevel(kEnableCount);
  uint64_t next_on_mem[2] = {0, 0};
  uint64_t reseeks[2] = {0, 0};
  // One tracker for both passes: its destructor clears all sync point
  // callbacks, including the fixture's.
  HeadMarkTracker tracker;
  for (int enabled = 0; enabled < 2; ++enabled) {
    SCOPED_TRACE("enabled=" + std::to_string(enabled));
    tracker.Reset();
    Options options = ConversionOptions(enabled ? 10 : 0);
    Reset(options);

    ASSERT_OK(Put(ConvKey(500), "live"));
    PutThenDelete(0, 200);
    // First conversion, inside M1: [k0000, k0500).
    ASSERT_EQ(ScanAll("k", ReadOptions()).size(), 1);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());

    PutThenDelete(200, 300);
    // Second conversion, inside M2. It also starts at k0000.
    ASSERT_EQ(ScanAll("", ReadOptions()).size(), 1);
    if (enabled) {
      const std::vector<std::pair<std::string, std::string>> expected_ranges = {
          {ConvKey(0), ConvKey(500)}, {ConvKey(0), ConvKey(500)}};
      ASSERT_EQ(attempted_ranges_, expected_ranges);
      ASSERT_EQ(Inserted(options), 2);
      // 399, not 400: the first conversion was inserted at the scan's
      // snapshot, which is the sequence number of the Delete of k0199. A
      // tombstone covers only smaller sequence numbers, so that Delete is not
      // covered, and DBIter sees it as a visible tombstone.
      ASSERT_EQ(dropped_keys_added_, 399);
    } else {
      ASSERT_TRUE(attempted_ranges_.empty());
      ASSERT_EQ(dropped_keys_added_, 0);
    }

    // A third scan shows how the M1 entries are skipped.
    get_perf_context()->Reset();
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(500), "live"}};
    ASSERT_EQ(ScanFromFirst(), expected);
    next_on_mem[enabled] = get_perf_context()->next_on_memtable_count;
    reseeks[enabled] = get_perf_context()->internal_range_del_reseek_count;
    // No more conversions: the duplicate check discards the same run.
    ASSERT_EQ(Inserted(options), enabled ? 2 : 0);
    ASSERT_EQ(tracker.uses, 0);
  }
  SetPerfLevel(kDisable);
  // Enabled: the scan still steps over M2's own 200 entries one by one,
  // because M2's tombstone is in the same memtable. M2's tombstone covers M1's
  // 400 entries from a newer sorted run, so a cascading seek skips them. The
  // baseline steps over all 600 entries.
  ASSERT_GE(next_on_mem[1], 200);
  ASSERT_GE(next_on_mem[0], next_on_mem[1] + 390);
  ASSERT_GE(reseeks[1], 1);
}

// A forward head mark moves a seek, and the run after the moved seek counts
// dropped keys. Worked example with made-up ids: immutable memtable M1 holds
// Put of ids 100..199 and DeleteRange [k0100, k0200). The mutable memtable M2
// holds Put and Delete of ids 0..49 and the queue head k0060. Live key k0500
// ends the data. A consumer reads only the head, so the first scan publishes
// a mark in M2 and converts [k0000, k0060), but never reaches M1. Then the
// head is removed, in one of two ways:
// - Delete(k0060). The second scan's seek moves over the mark to k0060, the
//   run starts at the Delete of k0060, and the 100 dropped M1 entries reach
//   the threshold, so [k0060, k0500) is converted.
// - DeleteRange [k0060, k0061). The range tombstone is in M2, the mutable
//   memtable, so the merging iterator drops k0060 without recording it. The
//   run after the moved seek then starts at the first dropped M1 key, so
//   [k0100, k0500) is converted.
// A third scan skips M1 with a cascading seek.
TEST_F(DBRangeDelDroppedKeyConversionTest, HeadMarkSeekThenDroppedKeys) {
  // One tracker for both passes: its destructor clears all sync point
  // callbacks, including the fixture's.
  HeadMarkTracker tracker;
  for (bool range_delete : {false, true}) {
    SCOPED_TRACE(range_delete ? "DeleteRange head" : "Delete head");
    tracker.Reset();
    Options options = ConversionOptions(/*threshold=*/10);
    options.range_conversion_head_marks = true;
    Reset(options);

    ASSERT_OK(Put(ConvKey(500), "live"));
    PutThenDeleteRange(100, 200, 200);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    ASSERT_OK(Put(ConvKey(60), "head"));
    PutThenDelete(0, 50);

    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->Seek("");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), ConvKey(60));
    }
    ASSERT_EQ(tracker.uses, 0);
    const std::vector<std::pair<std::string, std::string>> first_ranges = {
        {ConvKey(0), ConvKey(60)}};
    ASSERT_EQ(attempted_ranges_, first_ranges);
    ASSERT_EQ(dropped_keys_added_, 0);

    if (range_delete) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 ConvKey(60), ConvKey(61)));
    } else {
      ASSERT_OK(Delete(ConvKey(60)));
    }
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      iter->Seek("");
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key().ToString(), ConvKey(500));
      ASSERT_OK(iter->status());
    }
    ASSERT_EQ(tracker.uses, 1);
    const std::vector<std::pair<std::string, std::string>> ranges = {
        {ConvKey(0), ConvKey(60)},
        {ConvKey(range_delete ? 100 : 60), ConvKey(500)}};
    ASSERT_EQ(attempted_ranges_, ranges);
    ASSERT_EQ(dropped_keys_added_, 100);
    ASSERT_EQ(Inserted(options), 2);

    SetPerfLevel(kEnableCount);
    get_perf_context()->Reset();
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(500), "live"}};
    ASSERT_EQ(ScanFromFirst(), expected);
    ASSERT_GE(get_perf_context()->internal_range_del_reseek_count, 1);
    SetPerfLevel(kDisable);
    for (int k = 0; k < 200; ++k) {
      ASSERT_EQ(Get(ConvKey(k)), "NOT_FOUND") << k;
    }
    ASSERT_EQ(Get(ConvKey(500)), "live");
  }
}

// A reverse head mark moves a seek, the run below it starts at a dropped key,
// and the converted range ends at the mark's usable end. Worked example with
// made-up ids: live key k0000.
// Immutable memtable M1 holds Put of ids 100..199 and DeleteRange [k0100,
// k0200). The mutable memtable M2 holds Put of ids 300..399, consumed from
// the largest id. The first scan, SeekForPrev("k9999"), sees the deletes of
// ids 399..350, stops at the live head k0349, publishes a reverse mark and
// converts [k0350, k9999). Then ids 349..300 are deleted. The second scan's
// seek moves down over the mark. Its run holds the deletes of ids 349..300
// and the 100 dropped M1 entries, and it ends at the live k0000, so the run
// starts at k0100. The scan did not read above the mark's usable end k0349,
// so [k0100, k0349) is converted, and the delete of k0349 stays a point
// tombstone.
TEST_F(DBRangeDelDroppedKeyConversionTest, ReverseHeadMarkThenDroppedKeys) {
  Options options = ConversionOptions(/*threshold=*/10);
  options.range_conversion_head_marks = true;
  Reset(options);

  ASSERT_OK(Put(ConvKey(0), "live"));
  PutThenDeleteRange(100, 200, 200);
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 300; i < 400; ++i) {
    ASSERT_OK(Put(ConvKey(i), "v"));
  }
  for (int i = 399; i >= 350; --i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }

  HeadMarkTracker tracker;
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekForPrev("k9999");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), ConvKey(349));
  }
  ASSERT_EQ(tracker.reverse_uses, 0);
  const std::vector<std::pair<std::string, std::string>> first_ranges = {
      {ConvKey(350), "k9999"}};
  ASSERT_EQ(attempted_ranges_, first_ranges);

  for (int i = 349; i >= 300; --i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekForPrev("k9999");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key().ToString(), ConvKey(0));
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(tracker.reverse_uses, 1);
  const std::vector<std::pair<std::string, std::string>> ranges = {
      {ConvKey(350), "k9999"}, {ConvKey(100), ConvKey(349)}};
  ASSERT_EQ(attempted_ranges_, ranges);
  ASSERT_EQ(dropped_keys_added_, 100);
  ASSERT_EQ(Inserted(options), 2);

  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(0), "live"}};
  ASSERT_EQ(ScanFromFirst(), expected);
  for (int k = 1; k < 400; ++k) {
    ASSERT_EQ(Get(ConvKey(k)), "NOT_FOUND") << k;
  }
}

// Every public seek clears the dropped-key record of the merging iterator,
// including SeekWithHeadMarks() and SeekForPrevWithHeadMarks(), which DBIter
// uses for its seeks when range_conversion_head_marks is on. Otherwise drops
// that a Next() recorded before the seek would be added to the first run
// after the seek. In both cases below, the threshold is 30, the Next() drops
// 20 keys, and the seek drops fewer than 30, so nothing may be converted. If
// the seek kept the 20 old drops, the run after the seek would reach the
// threshold.
// - Forward (made-up ids): immutable memtable M1 holds k0050..k0069 and
//   k0100..k0119, each group under a DeleteRange. The mutable memtable holds
//   the live keys k0040, k0080 and k0120, and deletes of k0041..k0044. Next()
//   from k0040 counts the 4 deletes, then drops k0050..k0069 and stops at
//   k0080. The run of 24 entries is too short. A run was open during the
//   drops, so the record holds no dropped key (DroppedKeyInfo::want_key), and
//   the next run can start at a key that Seek(k0095) drops. Seek(k0095) drops
//   k0100..k0119 (20 entries) and stops at k0120. Kept old drops would make
//   that run 40 entries, and [k0100, k0120) would be converted.
// - Reverse (made-up ids): M1 holds k0100..k0119 under a DeleteRange. The
//   mutable memtable holds the live keys k0090 and k0120. Next() from k0090
//   drops k0100..k0119 and stops at k0120 with a run of 20 entries.
//   SeekForPrev(k0110) drops k0110..k0100 (11 entries; the drop of the target
//   k0110 counts too, a known over-count) and stops at k0090. Kept old drops
//   would make that run 31 entries, and [k0100, k0110) would be converted.
TEST_F(DBRangeDelDroppedKeyConversionTest, HeadMarkSeeksClearDroppedKeys) {
  for (bool reverse : {false, true}) {
    SCOPED_TRACE(reverse ? "reverse" : "forward");
    Options options = ConversionOptions(/*threshold=*/30);
    options.range_conversion_head_marks = true;
    Reset(options);
    if (reverse) {
      PutThenDeleteRange(100, 120, 120);
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
      ASSERT_OK(Put(ConvKey(90), "live90"));
      ASSERT_OK(Put(ConvKey(120), "live120"));
    } else {
      PutThenDeleteRange(50, 70, 70);
      PutThenDeleteRange(100, 120, 120);
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
      ASSERT_OK(Put(ConvKey(40), "live40"));
      for (int i = 41; i <= 44; ++i) {
        ASSERT_OK(Delete(ConvKey(i)));
      }
      ASSERT_OK(Put(ConvKey(80), "live80"));
      ASSERT_OK(Put(ConvKey(120), "live120"));
    }

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek(ConvKey(reverse ? 90 : 40));
    ASSERT_TRUE(iter->Valid());
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(reverse ? 120 : 80));
    ASSERT_EQ(dropped_keys_added_, 20);
    if (reverse) {
      iter->SeekForPrev(ConvKey(110));
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), ConvKey(90));
    } else {
      iter->Seek(ConvKey(95));
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), ConvKey(120));
    }
    ASSERT_OK(iter->status());
    iter.reset();
    // Only the drops of the seek are added: 20 forward, 11 reverse.
    ASSERT_EQ(dropped_keys_added_, reverse ? 31 : 40);
    ASSERT_TRUE(attempted_ranges_.empty());
    ASSERT_EQ(Inserted(options), 0);
  }
}

// Drops in the mutable memtable are not reported, because a tombstone converted
// from them would go into that same memtable. After the memtable becomes
// immutable, the same drops are reported.
TEST_F(DBRangeDelDroppedKeyConversionTest, MutableMemtableIgnored) {
  Options options = ConversionOptions(/*threshold=*/10);
  Reset(options);

  ASSERT_OK(Put(ConvKey(500), "live"));
  PutThenDeleteRange(0, 100, 100);

  ASSERT_EQ(ScanAll("", ReadOptions()).size(), 1);
  ASSERT_EQ(dropped_keys_added_, 0);
  ASSERT_EQ(Inserted(options), 0);
  ASSERT_EQ(Discarded(options), 0);

  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  // A conversion needs a read seqno above the earliest seqno of the mutable
  // memtable (see DBIter::MaybeInsertRangeTombstone()), so one more write
  // follows the switch. It deletes a key that does not exist.
  ASSERT_OK(Delete(ConvKey(999)));
  // A new iterator: the 100 Puts are now in an immutable memtable.
  ASSERT_EQ(ScanAll("", ReadOptions()).size(), 1);
  ASSERT_EQ(dropped_keys_added_, 100);
  // The run of 100 dropped keys ends at the live key k0500.
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(0), ConvKey(500)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_EQ(Inserted(options), 1);
}

// The threshold counts each dropped entry once, so several dropped versions of
// one key count several times, while a visible point tombstone counts once per
// key. With threshold 2, an immutable memtable holds live k0000 and, after it,
// keys that a DeleteRange in the same memtable covers. The live key k0009 is
// in the mutable memtable:
// - one_key: 3 versions of k0001. The run counts 3.
// - two_keys: one version each of k0001 and k0002. The run counts 2.
// Both reach the threshold, so [k0001, k0009) is converted. Both directions
// are checked.
TEST_F(DBRangeDelDroppedKeyConversionTest, EachDroppedVersionCounts) {
  for (const bool two_keys : {false, true}) {
    for (const bool reverse : {false, true}) {
      SCOPED_TRACE(std::string(two_keys ? "two_keys" : "one_key") +
                   (reverse ? " reverse" : " forward"));
      Options options = ConversionOptions(/*threshold=*/2);
      Reset(options);
      ASSERT_OK(Put(ConvKey(0), "live"));
      ASSERT_OK(Put(ConvKey(1), "v1"));
      if (two_keys) {
        ASSERT_OK(Put(ConvKey(2), "v1"));
      } else {
        ASSERT_OK(Put(ConvKey(1), "v2"));
        ASSERT_OK(Put(ConvKey(1), "v3"));
      }
      ASSERT_OK(db_->DeleteRange(WriteOptions(), ConvKey(1), ConvKey(3)));
      ASSERT_OK(dbfull()->TEST_SwitchMemtable());
      // A write to the new mutable memtable, so that the scan's sequence
      // number is above that memtable's earliest one and conversion can insert.
      ASSERT_OK(Put(ConvKey(9), "live"));

      std::vector<std::string> keys;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      if (reverse) {
        for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
          keys.push_back(iter->key().ToString());
        }
      } else {
        for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
          keys.push_back(iter->key().ToString());
        }
      }
      ASSERT_OK(iter->status());
      std::vector<std::string> expected = {ConvKey(0), ConvKey(9)};
      if (reverse) {
        std::reverse(expected.begin(), expected.end());
      }
      ASSERT_EQ(keys, expected);
      ASSERT_EQ(dropped_keys_added_, two_keys ? 2 : 3);
      const std::vector<std::pair<std::string, std::string>> expected_ranges = {
          {ConvKey(1), ConvKey(9)}};
      ASSERT_EQ(attempted_ranges_, expected_ranges);
      ASSERT_EQ(Inserted(options), 1);
    }
  }
}

// A live key is never covered: neither a live key between dropped keys, nor a
// live key whose older version is dropped right before the next run.
TEST_F(DBRangeDelDroppedKeyConversionTest, NoLiveKeyDeleted) {
  Options options = ConversionOptions(/*threshold=*/5);
  Reset(options);

  // M1 (immutable later): Put k0000..k0019 and k0050, then DeleteRange
  // [k0000, k0100), then Put k0010 and k0050 again. k0010 and k0050 are live,
  // and the same-run tombstone drops their older versions.
  ASSERT_OK(Put(ConvKey(50), "old"));
  PutThenDeleteRange(0, 20, 100);
  ASSERT_OK(Put(ConvKey(10), "live10"));
  ASSERT_OK(Put(ConvKey(50), "live50"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());

  // M2 (mutable): visible tombstones k0200..k0209 and live key k0300.
  for (int i = 200; i < 210; ++i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }
  ASSERT_OK(Put(ConvKey(300), "live300"));

  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(10), "live10"},
      {ConvKey(50), "live50"},
      {ConvKey(300), "live300"}};
  for (int round = 0; round < 3; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    ASSERT_EQ(ScanAll("", ReadOptions()), expected);
    ASSERT_EQ(Get(ConvKey(10)), "live10");
    ASSERT_EQ(Get(ConvKey(50)), "live50");
    ASSERT_EQ(Get(ConvKey(300)), "live300");
    // Also start a scan right at a live key whose older version is dropped.
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek(ConvKey(10));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(10));
    iter->Next();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(50));
    ASSERT_OK(iter->status());
  }
  for (int live : {10, 50, 300}) {
    ASSERT_TRUE(NoRangeCovers(ConvKey(live))) << live;
  }
  // Conversions happened: [k0000, k0010) from 10 dropped keys, and runs that
  // start at the visible tombstones of M2.
  ASSERT_GE(Inserted(options), 2);
  ASSERT_GT(dropped_keys_added_, 0);
  ASSERT_OK(Flush());
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
}

// Builds an immutable memtable that holds an older version of a key, a
// DeleteRange over it, and a newer version (a Put or a Merge). DBIter returns
// the newer version, then MergingIterator drops the older one. The next run
// must not start at that user key. In the max_skip variant, the key has many
// newer versions, so DBIter reseeks past all versions of the key while it
// skips them. That reseek jumps over the older version, so this variant covers
// a run that starts at the next dropped key after a DBIter reseek.
TEST_F(DBRangeDelDroppedKeyConversionTest, OverwriteVariants) {
  enum class Variant { kPut, kMerge, kMaxSkip };
  for (Variant variant : {Variant::kPut, Variant::kMerge, Variant::kMaxSkip}) {
    SCOPED_TRACE("variant=" + std::to_string(static_cast<int>(variant)));
    Options options = ConversionOptions(/*threshold=*/3);
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    if (variant == Variant::kMaxSkip) {
      options.max_sequential_skip_in_iterations = 2;
    }
    Reset(options);

    // M1: DeleteRange [k0000, k0100) covers the old versions of k0010..k0019,
    // then k0010 gets a newer version.
    PutThenDeleteRange(10, 20, 100);
    std::string expected10;
    if (variant == Variant::kMerge) {
      ASSERT_OK(Merge(ConvKey(10), "m1"));
      ASSERT_OK(Merge(ConvKey(10), "m2"));
      expected10 = "m1,m2";
    } else if (variant == Variant::kMaxSkip) {
      for (int v = 0; v < 6; ++v) {
        ASSERT_OK(Put(ConvKey(10), "new" + std::to_string(v)));
      }
      expected10 = "new5";
    } else {
      ASSERT_OK(Put(ConvKey(10), "new"));
      expected10 = "new";
    }
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // M2: visible tombstones and a live key.
    for (int i = 200; i < 205; ++i) {
      ASSERT_OK(Delete(ConvKey(i)));
    }
    ASSERT_OK(Put(ConvKey(300), "live300"));

    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(10), expected10}, {ConvKey(300), "live300"}};
    for (int round = 0; round < 3; ++round) {
      SCOPED_TRACE("round=" + std::to_string(round));
      ASSERT_EQ(ScanAll("", ReadOptions()), expected);
      ASSERT_EQ(Get(ConvKey(10)), expected10);
    }
    ASSERT_TRUE(NoRangeCovers(ConvKey(10)));
    ASSERT_TRUE(NoRangeCovers(ConvKey(300)));
    ASSERT_GE(Inserted(options), 1);
    // kPut and kMerge: the first dropped key is the old k0010, equal to the
    // live key that DBIter just returned, so the run starts at the next
    // dropped user key, k0011, and counts only k0011..k0019, which the range
    // covers. kMaxSkip: the reseek jumps over the old k0010, so the run
    // starts at k0011 and counts k0011..k0019 too. So only kPut and kMerge
    // check that the drops of the smallest user key are left out (they count
    // 10 without that rule); kMaxSkip counts 9 either way.
    ASSERT_EQ(dropped_keys_added_, 9);
    if (variant == Variant::kMaxSkip) {
      ASSERT_GT(
          options.statistics->getTickerCount(NUMBER_OF_RESEEKS_IN_ITERATION),
          0);
    }
    ASSERT_OK(Flush());
    ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  }
}

// The reverse form of OverwriteVariants: a reverse scan steps over visible
// tombstones, then over k0019..k0011 and the old version of k0010, which the
// same-run DeleteRange drops, and stops at the live k0010. The range starts
// at k0011, so only the 9 drops of k0011..k0019 count, not the old k0010.
TEST_F(DBRangeDelDroppedKeyConversionTest,
       ReverseOverwriteCountsOnlyCoveredDrops) {
  Options options = ConversionOptions(/*threshold=*/3);
  Reset(options);
  PutThenDeleteRange(10, 20, 100);
  ASSERT_OK(Put(ConvKey(10), "new"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 200; i < 205; ++i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }
  ASSERT_OK(Put(ConvKey(300), "live300"));

  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(300));
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(10));
    ASSERT_EQ(iter->value(), "new");
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  ASSERT_EQ(dropped_keys_added_, 9);
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(11), ConvKey(300)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_EQ(Get(ConvKey(10)), "new");
}

// Drops in SST files below L0, read through LevelIterator. The DeleteRange
// and the 50 keys that it covers are compacted into several files of one
// level, so the range tombstone is cut at each file boundary, and
// LevelIterator returns a sentinel key at the end of each file. A snapshot
// keeps the covered keys.
TEST_F(DBRangeDelDroppedKeyConversionTest, LevelIteratorDropsAcrossFiles) {
  Options options = ConversionOptions(/*threshold=*/5);
  options.compression = kNoCompression;
  // About 200 bytes per key, so the 50 keys fill several 4 KB files.
  options.target_file_size_base = 4 << 10;
  Reset(options);
  Random rnd(301);
  for (int i = 0; i < 50; ++i) {
    ASSERT_OK(Put(ConvKey(i), rnd.RandomString(200)));
  }
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             ConvKey(0), ConvKey(100)));
  ASSERT_OK(Flush());
  CompactRangeOptions cro;
  cro.bottommost_level_compaction = BottommostLevelCompaction::kForce;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
  ASSERT_GT(TotalTableFiles(), 1);
  ASSERT_OK(Put(ConvKey(500), "live"));

  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(500), "live"}};
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  ASSERT_EQ(dropped_keys_added_, 50);
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(0), ConvKey(500)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_EQ(Inserted(options), 1);
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  db_->ReleaseSnapshot(snapshot);
}

// Reverse scans with iterate_lower_bound and with prefix_same_as_start. An
// older SST file holds the live k0005 and k0009. A newer immutable memtable
// holds k0010..k0019 and a DeleteRange [k0010, k0100) over them, and the
// mutable memtable holds the live k0500. Both scans step back over the
// dropped keys to k0009, then to k0005, where the bound scan stops because
// k0005 is below the bound k0008. No converted range may cover a live key, a
// range from the bound scan starts at or above the bound, and a range from
// the prefix scan stays inside the prefix "k00".
TEST_F(DBRangeDelDroppedKeyConversionTest, ReverseBoundAndPrefix) {
  for (bool use_prefix : {false, true}) {
    SCOPED_TRACE(use_prefix ? "prefix" : "lower bound");
    Options options = ConversionOptions(/*threshold=*/5);
    options.prefix_extractor.reset(NewFixedPrefixTransform(3));
    Reset(options);
    ASSERT_OK(Put(ConvKey(5), "live5"));
    ASSERT_OK(Put(ConvKey(9), "live9"));
    ASSERT_OK(Flush());
    PutThenDeleteRange(10, 20, 100);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    ASSERT_OK(Put(ConvKey(500), "live500"));

    std::vector<std::string> keys;
    {
      ReadOptions ro;
      std::string lower_key = ConvKey(8);
      Slice lower = lower_key;
      std::unique_ptr<Iterator> iter;
      if (use_prefix) {
        ro.prefix_same_as_start = true;
        iter.reset(db_->NewIterator(ro));
        iter->SeekForPrev(ConvKey(99));
      } else {
        ro.total_order_seek = true;
        ro.iterate_lower_bound = &lower;
        iter.reset(db_->NewIterator(ro));
        iter->SeekToLast();
      }
      for (; iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      ASSERT_OK(iter->status());
    }
    const std::vector<std::string> expected_keys =
        use_prefix ? std::vector<std::string>{ConvKey(9), ConvKey(5)}
                   : std::vector<std::string>{ConvKey(500), ConvKey(9)};
    ASSERT_EQ(keys, expected_keys);
    ASSERT_EQ(dropped_keys_added_, 10);
    ASSERT_TRUE(NoRangeCovers(ConvKey(5)));
    ASSERT_TRUE(NoRangeCovers(ConvKey(9)));
    for (const auto& range : attempted_ranges_) {
      if (use_prefix) {
        ASSERT_EQ(range.first.substr(0, 3), "k00");
        ASSERT_LE(range.second, ConvKey(99));
      } else {
        ASSERT_GE(range.first, ConvKey(8));
      }
    }
    ASSERT_EQ(Get(ConvKey(5)), "live5");
    ASSERT_EQ(Get(ConvKey(500)), "live500");
  }
}

// With user-defined timestamps, read-path conversion is off (see the DBIter
// constructor), so no scan counts dropped keys or converts. The case: "a",
// k0001 to k0005 and k0009 are written at timestamp 1, and a DeleteRange at
// timestamp 2 covers k0001 to k0005 in the same memtable, which then becomes
// immutable. A forward scan from k0000 or a reverse scan from k0008 at the
// max timestamp steps over the dropped keys. A conversion would get the
// timestamp of its end key (k0009 at timestamp 1 forward, k0008 at the
// minimum timestamp reverse), so a read at timestamp 1 would see it. That
// read must still find k0001 to k0005.
TEST_F(DBRangeDelDroppedKeyConversionTest, UdtOlderTimestampReadAfterDrops) {
  for (bool reverse : {false, true}) {
    SCOPED_TRACE(reverse ? "reverse" : "forward");
    Options options = ConversionOptions(/*threshold=*/3);
    options.comparator = BytewiseComparatorWithU64Ts();
    Reset(options);
    ColumnFamilyHandle* cf = db_->DefaultColumnFamily();
    std::string ts_buf;
    auto ts = [&](uint64_t t) { return EncodeU64Ts(t, &ts_buf).ToString(); };
    ASSERT_OK(db_->Put(WriteOptions(), cf, "a", ts(1), "v1"));
    for (int i : {1, 2, 3, 4, 5, 9}) {
      ASSERT_OK(db_->Put(WriteOptions(), cf, ConvKey(i), ts(1), "v1"));
    }
    ASSERT_OK(
        db_->DeleteRange(WriteOptions(), cf, ConvKey(0), ConvKey(6), ts(2)));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // The mutable memtable must not be empty for a conversion.
    ASSERT_OK(db_->Put(WriteOptions(), cf, "z", ts(3), "vz"));

    Slice max_ts = MaxU64Ts();
    ReadOptions latest_ro;
    latest_ro.timestamp = &max_ts;
    {
      std::unique_ptr<Iterator> iter(db_->NewIterator(latest_ro));
      if (reverse) {
        iter->SeekForPrev(ConvKey(8));
      } else {
        iter->Seek(ConvKey(0));
      }
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), reverse ? "a" : ConvKey(9));
      ASSERT_OK(iter->status());
    }
    ASSERT_EQ(dropped_keys_added_, 0);
    ASSERT_TRUE(attempted_ranges_.empty());

    const std::string ts1 = ts(1);
    Slice old_ts = ts1;
    ReadOptions old_ro;
    old_ro.timestamp = &old_ts;
    for (const std::string& key :
         {std::string("a"), ConvKey(1), ConvKey(2), ConvKey(3), ConvKey(4),
          ConvKey(5), ConvKey(9)}) {
      std::string value;
      ASSERT_OK(db_->Get(old_ro, key, &value));
      ASSERT_EQ(value, "v1");
    }
  }
}

// A gap of dropped keys followed by a key past the upper bound or outside the
// seek prefix: DBIter does not read the dropped keys, and nothing is
// converted.
TEST_F(DBRangeDelDroppedKeyConversionTest, BoundAndPrefix) {
  for (bool use_prefix : {false, true}) {
    SCOPED_TRACE(use_prefix ? "prefix" : "upper bound");
    Options options = ConversionOptions(/*threshold=*/5);
    options.prefix_extractor.reset(NewFixedPrefixTransform(3));
    Reset(options);
    PutThenDeleteRange(0, 20, 100);
    ASSERT_OK(Put(ConvKey(500), "live"));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());

    ReadOptions ro;
    std::string upper_key = ConvKey(100);
    Slice upper = upper_key;
    std::string start;
    if (use_prefix) {
      ro.prefix_same_as_start = true;
      // In the "k00" prefix and smaller than every key.
      start = "k00";
    } else {
      ro.total_order_seek = true;
      ro.iterate_upper_bound = &upper;
    }
    ASSERT_TRUE(ScanAll(start, ro).empty());
    ASSERT_EQ(dropped_keys_added_, 0);
    ASSERT_EQ(Inserted(options), 0);
    ASSERT_EQ(Get(ConvKey(500)), "live");

    // The same scan without the bound or the prefix limit reaches k0500
    // after the gap, so it counts the 20 dropped keys. So the bound or the
    // prefix check, not a missing record, kept the scan above from counting.
    ReadOptions full_ro;
    full_ro.total_order_seek = true;
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(500), "live"}};
    ASSERT_EQ(ScanAll("", full_ro), expected);
    ASSERT_EQ(dropped_keys_added_, 20);
  }
}

// Prev and Next around a live key that follows a gap of dropped keys.
TEST_F(DBRangeDelDroppedKeyConversionTest, PrevThenNext) {
  Options options = ConversionOptions(/*threshold=*/5);
  Reset(options);
  ASSERT_OK(Put(ConvKey(1), "live1"));
  for (int i = 10; i < 30; ++i) {
    ASSERT_OK(Put(ConvKey(i), "v"));
  }
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             ConvKey(5), ConvKey(100)));
  ASSERT_OK(Put(ConvKey(40), "live40"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 200; i < 210; ++i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }
  ASSERT_OK(Put(ConvKey(300), "live300"));

  // Each step: true for Next(), false for Prev(), and the expected key.
  const std::vector<std::pair<bool, int>> steps = {{true, 40},  {false, 1},
                                                   {true, 40},  {true, 300},
                                                   {false, 40}, {true, 300}};
  for (int round = 0; round < 3; ++round) {
    SCOPED_TRACE("round=" + std::to_string(round));
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek("");
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(1));
    for (const auto& step : steps) {
      if (step.first) {
        iter->Next();
      } else {
        iter->Prev();
      }
      ASSERT_TRUE(iter->Valid());
      ASSERT_EQ(iter->key(), ConvKey(step.second));
    }
    iter->Next();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
  }
  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(1), "live1"},
      {ConvKey(40), "live40"},
      {ConvKey(300), "live300"}};
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  ASSERT_TRUE(NoRangeCovers(ConvKey(1)));
  ASSERT_TRUE(NoRangeCovers(ConvKey(40)));
  ASSERT_GE(Inserted(options), 1);
  ASSERT_GT(dropped_keys_added_, 0);
}

// A gap of dropped keys followed only by a key that is not visible at the
// scan's snapshot. The run holds only dropped keys, and it ends at saved_key_,
// the invisible k0050: at the end of the scan (the upper bound stops it), and
// at a prefix boundary (live k0150 is outside the "k00" prefix of the seek
// key). The range [k0000, k0050) does not cover k0050, whose only version is
// newer than the snapshot. The mutable memtable gets a write before the
// snapshot, so that the snapshot is not older than that memtable and the
// insert can happen.
TEST_F(DBRangeDelDroppedKeyConversionTest, DroppedOnlyRunEndsAtSavedKey) {
  for (bool use_prefix : {false, true}) {
    SCOPED_TRACE(use_prefix ? "prefix boundary" : "end of scan");
    Options options = ConversionOptions(/*threshold=*/5);
    options.prefix_extractor.reset(NewFixedPrefixTransform(3));
    Reset(options);
    PutThenDeleteRange(0, 20, 100);
    if (use_prefix) {
      ASSERT_OK(Put(ConvKey(150), "live150"));
    }
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // Outside the scan in both variants.
    ASSERT_OK(Put("z", "vz"));
    const Snapshot* snap = db_->GetSnapshot();
    // Not visible at the snapshot.
    ASSERT_OK(Put(ConvKey(50), "after"));

    ReadOptions ro;
    ro.snapshot = snap;
    std::string upper_key = ConvKey(100);
    Slice upper = upper_key;
    std::string start;
    if (use_prefix) {
      ro.prefix_same_as_start = true;
      start = "k00";
    } else {
      ro.total_order_seek = true;
      ro.iterate_upper_bound = &upper;
    }
    ASSERT_TRUE(ScanAll(start, ro).empty());
    ASSERT_EQ(dropped_keys_added_, 20);
    const std::vector<std::pair<std::string, std::string>> expected_ranges = {
        {ConvKey(0), ConvKey(50)}};
    ASSERT_EQ(attempted_ranges_, expected_ranges);
    ASSERT_EQ(Inserted(options), 1);
    ASSERT_TRUE(ScanAll(start, ro).empty());
    db_->ReleaseSnapshot(snap);

    ASSERT_TRUE(NoRangeCovers(ConvKey(50)));
    ASSERT_EQ(Get(ConvKey(50)), "after");
    std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(50), "after"}};
    if (use_prefix) {
      expected.emplace_back(ConvKey(150), "live150");
    }
    expected.emplace_back("z", "vz");
    ReadOptions total_order;
    total_order.total_order_seek = true;
    ASSERT_EQ(ScanAll("", total_order), expected);
  }
}

// The same dropped-only run as in DroppedOnlyRunEndsAtSavedKey, with a live
// key that the scan never sees between saved_key_ and the key that stops the
// scan. The run must end at saved_key_, because a range that ends at the key
// that stops the scan would delete that live key. In this test, key id N
// means ConvKey(N), for example k0025. An SST holds the live key, the
// immutable memtable holds Put of ids 0..19 and DeleteRange [k0000, k0030),
// and the mutable memtable holds "z" and, after the snapshot, k0025. The scan
// drops ids 0..19, then sees k0025 with no visible version, so saved_key_ is
// k0025. The scan then stops at "z" from the mutable memtable, and the run
// ends at k0025. The live key is hidden in two ways:
// - "upper bound": live k0035 is past the upper bound k0030. The SST iterator
//   stops at the bound, but the memtable iterator does not, so it reaches "z".
// - "prefix filter": live k0150 is outside the "k00" prefix of the seek key,
//   and the prefix Bloom filter of its SST skips the file, so the scan sees
//   "z" as the first key outside the prefix.
TEST_F(DBRangeDelDroppedKeyConversionTest, DroppedOnlyRunKeepsUnseenLiveKey) {
  struct Case {
    const char* name;
    int live_id;
    bool use_prefix;
  };
  const std::vector<Case> cases = {{"upper bound", 35, false},
                                   {"prefix filter", 150, true}};
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    const std::string live_key = ConvKey(c.live_id);
    Options options = ConversionOptions(/*threshold=*/5);
    options.prefix_extractor.reset(NewFixedPrefixTransform(3));
    BlockBasedTableOptions table_options;
    table_options.filter_policy.reset(NewBloomFilterPolicy(10, false));
    options.table_factory.reset(NewBlockBasedTableFactory(table_options));
    Reset(options);
    ASSERT_OK(Put(live_key, "live"));
    ASSERT_OK(Flush());
    PutThenDeleteRange(0, 20, 30);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // The scan stops at "z" in both cases.
    ASSERT_OK(Put("z", "vz"));
    const Snapshot* snap = db_->GetSnapshot();
    // Not visible at the snapshot.
    ASSERT_OK(Put(ConvKey(25), "after"));

    ReadOptions ro;
    ro.snapshot = snap;
    std::string upper_key = ConvKey(30);
    Slice upper = upper_key;
    std::string start;
    if (c.use_prefix) {
      ro.prefix_same_as_start = true;
      start = "k00";
    } else {
      ro.total_order_seek = true;
      ro.iterate_upper_bound = &upper;
    }
    ASSERT_TRUE(ScanAll(start, ro).empty());
    db_->ReleaseSnapshot(snap);
    ASSERT_EQ(dropped_keys_added_, 20);
    if (c.use_prefix) {
      // The filter, not the prefix check of DBIter, hid the live key.
      ASSERT_EQ(
          options.statistics->getTickerCount(NON_LAST_LEVEL_SEEK_FILTERED), 1);
    }

    // The live key survives the scan, in memory and after a flush.
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(25), "after"}, {live_key, "live"}, {"z", "vz"}};
    ReadOptions total_order;
    total_order.total_order_seek = true;
    ASSERT_EQ(ScanAll("", total_order), expected);
    ASSERT_EQ(Get(live_key), "live");
    ASSERT_OK(Flush());
    ASSERT_EQ(ScanAll("", total_order), expected);
    ASSERT_EQ(Get(live_key), "live");

    const std::vector<std::pair<std::string, std::string>> expected_ranges = {
        {ConvKey(0), ConvKey(25)}};
    ASSERT_EQ(attempted_ranges_, expected_ranges);
    ASSERT_EQ(Inserted(options), 1);
  }
}

// Refresh() to a new SuperVersion builds a new DBIter and a new internal
// iterator, so the DBIter must take the new iterator's dropped-key record
// (DBIter::SetIter()). Here the new SuperVersion also turns conversion on:
// the iterator is created while min_tombstones_for_range_conversion is 0,
// and SetOptions() sets it to 5 before the Refresh().
TEST_F(DBRangeDelDroppedKeyConversionTest, RefreshToNewSuperVersion) {
  Options options = ConversionOptions(/*threshold=*/0);
  Reset(options);
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  PutThenDeleteRange(0, 20, 100);
  ASSERT_OK(Put(ConvKey(500), "live"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put("z", "vz"));
  // The option is 0, so no drop is counted.
  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(500), "live"}, {"z", "vz"}};
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  ASSERT_EQ(dropped_keys_added_, 0);
  ASSERT_OK(
      dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "5"}}));

  ASSERT_OK(iter->Refresh());
  iter->Seek("");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(500));
  iter->Next();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), "z");
  ASSERT_OK(iter->status());
  ASSERT_EQ(dropped_keys_added_, 20);
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(0), ConvKey(500)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_EQ(Inserted(options), 1);
  iter.reset();
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
}

// DBImpl::NewInternalIterator() turns drop recording on only for reads that
// can use it: a positive conversion threshold, range deletions honored,
// read_tier kReadAllTier, and no user-defined timestamps. Without recording,
// the merging iterator returns no record. Recording with user-defined
// timestamps would not change any result, because DBIter never converts
// there, so this test checks the record directly. Each column family has a
// mutable memtable and an L0 file, because with one sorted run the builder
// returns that run's iterator instead of a merging iterator.
TEST_F(DBRangeDelDroppedKeyConversionTest, RecordingGates) {
  Options options = ConversionOptions(/*threshold=*/5);
  Reset(options);
  ColumnFamilyOptions udt_options(options);
  udt_options.comparator = BytewiseComparatorWithU64Ts();
  ColumnFamilyHandle* udt_cf = nullptr;
  ASSERT_OK(db_->CreateColumnFamily(udt_options, "udt", &udt_cf));
  // Close() destroys the handle.
  handles_.push_back(udt_cf);
  ASSERT_OK(Put("a", "v"));
  ASSERT_OK(Flush());
  ASSERT_OK(Put("b", "v"));
  std::string ts_buf;
  ASSERT_OK(
      db_->Put(WriteOptions(), udt_cf, "a", EncodeU64Ts(1, &ts_buf), "v"));
  ASSERT_OK(db_->Flush(FlushOptions(), udt_cf));
  ASSERT_OK(
      db_->Put(WriteOptions(), udt_cf, "b", EncodeU64Ts(2, &ts_buf), "v"));

  auto has_record = [&](const ReadOptions& ro, ColumnFamilyHandle* cf) {
    Arena arena;
    ScopedArenaPtr<InternalIterator> iter(
        dbfull()->NewInternalIterator(ro, &arena, kMaxSequenceNumber, cf));
    return iter->GetDroppedKeyInfo() != nullptr;
  };
  ASSERT_TRUE(has_record(ReadOptions(), db_->DefaultColumnFamily()));
  ReadOptions ignore_range_deletions;
  ignore_range_deletions.ignore_range_deletions = true;
  ASSERT_FALSE(has_record(ignore_range_deletions, db_->DefaultColumnFamily()));
  ReadOptions block_cache_tier;
  block_cache_tier.read_tier = kBlockCacheTier;
  ASSERT_FALSE(has_record(block_cache_tier, db_->DefaultColumnFamily()));
  ASSERT_FALSE(has_record(ReadOptions(), udt_cf));
  ASSERT_OK(
      dbfull()->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ASSERT_FALSE(has_record(ReadOptions(), db_->DefaultColumnFamily()));
}

// Refresh(snapshot) to a snapshot older than the mutable memtable, on an
// unchanged SuperVersion: the immutable memtable iterators are reused, and
// the scan drops keys at the older snapshot. Such a scan can neither convert
// nor publish a head mark, so Refresh() turns the dropped key copies off (see
// DBIter::UpdateDroppedKeysUsable()). The drops then never start a run, and
// nothing is inserted.
TEST_F(DBRangeDelDroppedKeyConversionTest, RefreshOlderSnapshot) {
  Options options = ConversionOptions(/*threshold=*/5);
  Reset(options);
  PutThenDeleteRange(0, 20, 100);
  ASSERT_OK(Put(ConvKey(500), "live"));
  const Snapshot* snap = db_->GetSnapshot();
  // A write after the snapshot, so that the next mutable memtable's earliest
  // sequence number is greater than the snapshot.
  ASSERT_OK(Put(ConvKey(600), "after"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 200; i < 210; ++i) {
    ASSERT_OK(Delete(ConvKey(i)));
  }

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  ASSERT_OK(iter->Refresh(snap));
  iter->Seek("");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(500));
  iter->Next();
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  ASSERT_EQ(dropped_keys_added_, 0);
  ASSERT_EQ(Inserted(options), 0);
  ASSERT_EQ(Discarded(options), 0);
  iter.reset();

  // An iterator created at the older snapshot turns the copies off too.
  ReadOptions snap_ro;
  snap_ro.snapshot = snap;
  iter.reset(db_->NewIterator(snap_ro));
  iter->Seek("");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(500));
  ASSERT_OK(iter->status());
  ASSERT_EQ(dropped_keys_added_, 0);
  ASSERT_EQ(Inserted(options), 0);
  iter.reset();
  db_->ReleaseSnapshot(snap);
  ASSERT_EQ(Get(ConvKey(500)), "live");
}

// While the active memtable holds at least
// range_tombstone_conversion_cache_invalidation_threshold range deletions, a
// conversion there does not invalidate the range tombstone cache, so later
// scans would only try it again. With head marks off, a new iterator then does
// not record drops at all, and an iterator that is refreshed in place after
// the memtable reaches that count asks for no dropped key copies. In both
// cases, no run starts at a dropped key. In this example, an immutable memtable
// holds 20 puts that its own DeleteRange hides, and the active memtable holds 3
// DeleteRanges over empty ranges.
TEST_F(DBRangeDelDroppedKeyConversionTest, TrackingOffAboveCacheThreshold) {
  int tracking_enabled = 0;
  SyncPoint::GetInstance()->SetCallBack(
      "MergeIteratorBuilder::EnableDroppedKeyTracking",
      [&](void* /*arg*/) { ++tracking_enabled; });
  struct Case {
    uint32_t cache_threshold;
    bool head_marks;
    bool used;
  };
  for (const Case& c : {Case{3, false, false}, Case{4, false, true},
                        Case{0, false, true}, Case{3, true, true}}) {
    SCOPED_TRACE("cache_threshold=" + std::to_string(c.cache_threshold) +
                 " head_marks=" + std::to_string(c.head_marks));
    Options options = ConversionOptions(/*threshold=*/5);
    options.range_tombstone_conversion_cache_invalidation_threshold =
        c.cache_threshold;
    options.range_conversion_head_marks = c.head_marks;
    Reset(options);
    PutThenDeleteRange(0, 20, 100);
    ASSERT_OK(Put(ConvKey(500), "live"));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    for (int i = 0; i < 3; ++i) {
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 ConvKey(700 + 2 * i), ConvKey(701 + 2 * i)));
    }

    tracking_enabled = 0;
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(500), "live"}};
    ASSERT_EQ(ScanAll("", ReadOptions()), expected);
    ASSERT_EQ(tracking_enabled, c.used ? 1 : 0);
    if (c.used) {
      ASSERT_EQ(dropped_keys_added_, 20);
      const std::vector<std::pair<std::string, std::string>> expected_ranges = {
          {ConvKey(0), ConvKey(500)}};
      ASSERT_EQ(attempted_ranges_, expected_ranges);
    } else {
      ASSERT_EQ(dropped_keys_added_, 0);
      ASSERT_TRUE(attempted_ranges_.empty());
    }
  }

  // An iterator built while the active memtable holds 2 range deletions
  // records drops. Its first seek lands past the hidden keys, so it converts
  // nothing. After a third range deletion, a refresh in place (same
  // SuperVersion) turns the key copies off, so the scan over the hidden keys
  // starts no run at a dropped key.
  Options options = ConversionOptions(/*threshold=*/5);
  options.range_tombstone_conversion_cache_invalidation_threshold = 3;
  Reset(options);
  PutThenDeleteRange(0, 20, 100);
  ASSERT_OK(Put(ConvKey(500), "live"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  for (int i = 0; i < 2; ++i) {
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               ConvKey(700 + 2 * i), ConvKey(701 + 2 * i)));
  }
  tracking_enabled = 0;
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->Seek(ConvKey(500));
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(tracking_enabled, 1);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             ConvKey(704), ConvKey(705)));
  ASSERT_OK(iter->Refresh());
  ASSERT_EQ(tracking_enabled, 1);
  dropped_keys_added_ = 0;
  attempted_ranges_.clear();
  iter->Seek("");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(500));
  ASSERT_EQ(dropped_keys_added_, 0);
  ASSERT_TRUE(attempted_ranges_.empty());
  iter.reset();
}

// MultiScan prunes the mutable memtable when it does not overlap the scan
// ranges. Then child 0 of the merging iterator is an immutable memtable, and
// its drops must be reported.
TEST_F(DBRangeDelDroppedKeyConversionTest, MultiScanPrunedMemtable) {
  Options options = ConversionOptions(/*threshold=*/10);
  Reset(options);
  PutThenDeleteRange(0, 20, 40);
  ASSERT_OK(Put(ConvKey(50), "live50"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  // The mutable memtable holds only keys outside the scan range.
  ASSERT_OK(Put("z", "outside"));

  // The same steps as MultiScan: an iterator with the range limit as upper
  // bound, Prepare() with the scan ranges, then Seek() to the range start.
  std::string upper_key = ConvKey(100);
  Slice upper = upper_key;
  ReadOptions ro;
  ro.iterate_upper_bound = &upper;
  MultiScanArgs scan_options(BytewiseComparator());
  scan_options.insert("k", upper_key);
  std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
  iter->Prepare(scan_options);
  std::vector<std::string> keys;
  for (iter->Seek("k"); iter->Valid(); iter->Next()) {
    keys.push_back(iter->key().ToString());
  }
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_EQ(keys, std::vector<std::string>({ConvKey(50)}));
  ASSERT_EQ(dropped_keys_added_, 20);
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(0), ConvKey(50)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_EQ(Inserted(options), 1);
  const std::vector<std::pair<std::string, std::string>> expected = {
      {ConvKey(50), "live50"}, {"z", "outside"}};
  ASSERT_EQ(ScanAll("", ReadOptions()), expected);
}

TEST_F(DBRangeDelDroppedKeyConversionTest, ReverseRunStartsAtDroppedKey) {
  // An immutable memtable holds puts k0100..k0299 under a DeleteRange
  // [k0100, k0300), and live keys k0050 and k0500 sit in the mutable
  // memtable. A reverse scan from k0500 drops k0299..k0100 and then reaches
  // the live key k0050, so the run of dropped keys becomes [k0100, k0500).
  // With a small max_sequential_skip_in_iterations, DBIter also reseeks, and
  // the results must stay the same.
  for (uint64_t max_skip : {uint64_t{8}, uint64_t{1}}) {
    SCOPED_TRACE("max_skip=" + std::to_string(max_skip));
    Options options = ConversionOptions(/*threshold=*/10);
    options.max_sequential_skip_in_iterations = max_skip;
    Reset(options);
    PutThenDeleteRange(100, 300, 300);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    ASSERT_OK(Put(ConvKey(50), "live50"));
    ASSERT_OK(Put(ConvKey(500), "live500"));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->SeekToLast();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(500));
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(50));
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    const std::vector<std::pair<std::string, std::string>> expected_ranges = {
        {ConvKey(100), ConvKey(500)}};
    ASSERT_EQ(attempted_ranges_, expected_ranges);
    ASSERT_EQ(dropped_keys_added_, 200);
    ASSERT_EQ(Inserted(options), 1);
    const std::vector<std::pair<std::string, std::string>> expected = {
        {ConvKey(50), "live50"}, {ConvKey(500), "live500"}};
    ASSERT_EQ(ScanAll("", ReadOptions()), expected);
  }
}

TEST_F(DBRangeDelDroppedKeyConversionTest, ReverseDropsBeforeFirstKey) {
  // An immutable memtable holds puts k0100..k0299 under a DeleteRange
  // [k0100, k0300), and the live key k0050 sits in the mutable memtable.
  // - SeekToLast() drops k0299..k0100 before it returns k0050. Nothing above
  //   the dropped keys was examined, so they do not start a run.
  // - SeekForPrev(k0400) drops the same keys, but it examined every key up to
  //   its target k0400, so the run of dropped keys is [k0100, k0400). The
  //   target is the end of the first run after SeekForPrev(), as for visible
  //   tombstones.
  for (bool seek_for_prev : {false, true}) {
    SCOPED_TRACE("seek_for_prev=" + std::to_string(seek_for_prev));
    Options options = ConversionOptions(/*threshold=*/10);
    Reset(options);
    PutThenDeleteRange(100, 300, 300);
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    ASSERT_OK(Put(ConvKey(50), "live50"));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    if (seek_for_prev) {
      iter->SeekForPrev(ConvKey(400));
    } else {
      iter->SeekToLast();
    }
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(50));
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    if (seek_for_prev) {
      const std::vector<std::pair<std::string, std::string>> expected_ranges = {
          {ConvKey(100), ConvKey(400)}};
      ASSERT_EQ(attempted_ranges_, expected_ranges);
      ASSERT_EQ(dropped_keys_added_, 200);
    } else {
      ASSERT_TRUE(attempted_ranges_.empty());
      ASSERT_EQ(dropped_keys_added_, 0);
    }
  }
}

TEST_F(DBRangeDelDroppedKeyConversionTest,
       ReverseDroppedOlderVersionOfLiveKey) {
  // k0050 has an old put under a DeleteRange [k0050, k0300) and a newer live
  // put above it. A reverse scan from k0500 drops k0299..k0100 and then the
  // old version of k0050, so the smallest dropped key is k0050, the live key
  // itself. The run must not start there, or the new tombstone would delete
  // the live version. It starts at the next larger dropped key, k0100.
  Options options = ConversionOptions(/*threshold=*/10);
  Reset(options);
  ASSERT_OK(Put(ConvKey(50), "old"));
  PutThenDeleteRange(100, 300, 300);
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                             ConvKey(50), ConvKey(300)));
  ASSERT_OK(Put(ConvKey(50), "new"));
  ASSERT_OK(dbfull()->TEST_SwitchMemtable());
  ASSERT_OK(Put(ConvKey(500), "live500"));

  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
  iter->SeekToLast();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(500));
  iter->Prev();
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(iter->key(), ConvKey(50));
  ASSERT_EQ(iter->value(), "new");
  iter.reset();
  const std::vector<std::pair<std::string, std::string>> expected_ranges = {
      {ConvKey(100), ConvKey(500)}};
  ASSERT_EQ(attempted_ranges_, expected_ranges);
  ASSERT_TRUE(NoRangeCovers(ConvKey(50)));
  ASSERT_EQ("new", Get(ConvKey(50)));
}

// Why this case matters: a reverse step uses the dropped keys of its record
// only if the start key D lies below K, the user key handled by the step
// before. Some records hold drops at or above K. This test builds one. A
// forward scan returns the merged key k0005, and DBIter reads its operands
// forward, so the internal iterator ends on the next key, k0030. Prev() then
// steps back over k0010..k0019 again, and the DeleteRange in the same
// immutable memtable drops them again. So the record of the first reverse step
// holds 10 drops, all above K (k0005), and no drop between that step's key
// and K. The step must ignore them.
//
// The test runs two cases:
// - Tombstone: point deletes of k0002 and k0003, then the live key k0001. The
//   run holds 2 point tombstones, below the threshold of 3, so nothing is
//   converted. If the step counted the 10 drops, the run would reach the
//   threshold and insert [k0002, k0005). The insert counter shows this, also
//   in a release build.
// - Live: the step stops at the live key k0001. If the step used the drops, the
//   run would start at k0010, above its end k0005, which is an inverted range.
TEST_F(DBRangeDelDroppedKeyConversionTest, ReverseDropsAboveKAreIgnored) {
  for (bool with_tombstones : {true, false}) {
    SCOPED_TRACE(with_tombstones ? "tombstone" : "live");
    Options options = ConversionOptions(/*threshold=*/3);
    options.merge_operator = MergeOperators::CreateStringAppendOperator();
    Reset(options);
    ASSERT_OK(Put(ConvKey(1), "live1"));
    if (with_tombstones) {
      ASSERT_OK(Delete(ConvKey(2)));
      ASSERT_OK(Delete(ConvKey(3)));
    }
    ASSERT_OK(Merge(ConvKey(5), "m"));
    PutThenDeleteRange(10, 20, 20);
    ASSERT_OK(Put(ConvKey(30), "live30"));
    ASSERT_OK(dbfull()->TEST_SwitchMemtable());
    // A conversion would go into this mutable memtable. "z" is outside the
    // scanned keys.
    ASSERT_OK(Put("z", "z"));

    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
    iter->Seek(ConvKey(5));
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(5));
    ASSERT_EQ(iter->value(), "m");
    iter->Prev();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(iter->key(), ConvKey(1));
    ASSERT_EQ(iter->value(), "live1");
    iter->Prev();
    ASSERT_FALSE(iter->Valid());
    ASSERT_OK(iter->status());
    iter.reset();

    // The statistics counters work in every build. The two test hooks below
    // need sync points, which only debug builds have.
    ASSERT_EQ(Inserted(options), 0);
    ASSERT_EQ(Discarded(options), 0);
    ASSERT_TRUE(attempted_ranges_.empty());
    ASSERT_EQ(dropped_keys_added_, 0);
  }
}

// A conversion right after a flush must not get the sequence number of the
// last flushed entry (see DBIter::MaybeInsertRangeTombstone()). The test
// builds the case where such a conversion would start at the smallest key of
// an L1 file:
// 1. L2 holds the live keys k60 and k65 (and k42 in the variant below).
// 2. One L1 file holds Put of k61, k62 and k63, and then DeleteRange
//    [k61, k65) as the last write, at sequence number S. A snapshot keeps the
//    covered puts in the file, so the file's smallest key is (k61, S,
//    kTypeRangeDeletion).
// 3. With no write after the flush, a reverse scan reads at S, which is also
//    the earliest sequence number of the mutable memtable. The scan drops the
//    3 covered puts, so a conversion of [k61, k65) at S would have the same
//    internal key as the start of the L1 file. Then a later reverse scan that
//    moves from that file to the file before it, or past the start of L1,
//    leaves a stale range tombstone entry in MergingIterator's heap.
// The test runs with and without an L1 file before the k61 file, which has its
// own range tombstone [k41, k45). It checks that the scan at S does not
// convert, and that a scan after one more write does.
TEST_F(DBRangeDelDroppedKeyConversionTest,
       NoConversionAtFlushedSequenceNumber) {
  for (bool earlier_l1_file : {false, true}) {
    SCOPED_TRACE(earlier_l1_file ? "earlier L1 file" : "one L1 file");
    Options options = ConversionOptions(/*threshold=*/2);
    options.num_levels = 4;
    Reset(options);
    ASSERT_OK(Put("k60", "v"));
    ASSERT_OK(Put("k65", "v"));
    if (earlier_l1_file) {
      // A key under [k41, k45), so that the compaction into L1 keeps that
      // range tombstone.
      ASSERT_OK(Put("k42", "v"));
    }
    CompactRangeOptions cro;
    cro.change_level = true;
    cro.target_level = 2;
    ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
    // Flushes the memtable and moves the new L0 file into L1.
    auto flush_to_l1 = [&]() {
      ASSERT_OK(Flush());
      ColumnFamilyMetaData meta;
      db_->GetColumnFamilyMetaData(&meta);
      ASSERT_EQ(1, meta.levels[0].files.size());
      ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                                  {meta.levels[0].files[0].name}, 1));
    };
    if (earlier_l1_file) {
      ASSERT_OK(Put("k40", "v"));
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 "k41", "k45"));
      flush_to_l1();
    }
    ASSERT_OK(Put("k61", "v"));
    ASSERT_OK(Put("k62", "v"));
    ASSERT_OK(Put("k63", "v"));
    const Snapshot* snapshot = db_->GetSnapshot();
    ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                               "k61", "k65"));
    const SequenceNumber flushed_seq = db_->GetLatestSequenceNumber();
    flush_to_l1();
    std::vector<std::vector<FileMetaData>> files;
    dbfull()->TEST_GetFilesMetaData(db_->DefaultColumnFamily(), &files);
    ASSERT_EQ(earlier_l1_file ? 2 : 1, files[1].size());
    ParsedInternalKey smallest;
    ASSERT_OK(ParseInternalKey(files[1].back().smallest.Encode(), &smallest,
                               /*log_err_key=*/false));
    ASSERT_EQ("k61", smallest.user_key.ToString());
    ASSERT_EQ(flushed_seq, smallest.sequence);
    ASSERT_EQ(kTypeRangeDeletion, smallest.type);

    std::vector<std::string> expected = {"k65", "k60"};
    if (earlier_l1_file) {
      expected.emplace_back("k40");
    }
    auto reverse_scan = [&]() {
      std::vector<std::string> keys;
      std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions()));
      for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
        keys.push_back(iter->key().ToString());
      }
      EXPECT_OK(iter->status());
      return keys;
    };
    ASSERT_EQ(flushed_seq, db_->GetLatestSequenceNumber());
    ASSERT_EQ(expected, reverse_scan());
    ASSERT_EQ(0, Inserted(options));
    ASSERT_EQ(1, Discarded(options));
    ASSERT_EQ(3, dropped_keys_added_);

    // A key in the mutable memtable, so that the memtable is a child of
    // MergingIterator in the next scans. The write also raises the read
    // sequence number above S, so the next scan converts [k61, k65).
    ASSERT_OK(Put("k3", "v"));
    expected.emplace_back("k3");
    ASSERT_EQ(expected, reverse_scan());
    ASSERT_EQ(1, Inserted(options));
    ASSERT_EQ(expected, reverse_scan());
    db_->ReleaseSnapshot(snapshot);
  }
}

// The L1 file of NoConversionAtFlushedSequenceNumber, imported into a new DB
// with CreateColumnFamilyWithImport(). The new column family's memtable has
// the new DB's last sequence number as its earliest sequence number, which is
// below S, and the import raises the DB's last sequence number to S. With no
// write after the import, a reverse scan reads at S and drops the 3 covered
// puts. A conversion of [k61, k65) at S would have the same internal key as the
// start of the imported L1 file. The import raises the memtable's ingest seqno
// barrier to S, so the memtable refuses the conversion. The test checks that
// the scan at S does not convert, and that a scan after one more write does.
TEST_F(DBRangeDelDroppedKeyConversionTest,
       NoConversionAtImportedSequenceNumber) {
  Options options = ConversionOptions(/*threshold=*/2);
  options.num_levels = 4;
  Reset(options);
  ASSERT_OK(Put("k60", "v"));
  ASSERT_OK(Put("k65", "v"));
  CompactRangeOptions cro;
  cro.change_level = true;
  cro.target_level = 2;
  ASSERT_OK(db_->CompactRange(cro, nullptr, nullptr));
  ASSERT_OK(Put("k61", "v"));
  ASSERT_OK(Put("k62", "v"));
  ASSERT_OK(Put("k63", "v"));
  const Snapshot* snapshot = db_->GetSnapshot();
  ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(), "k61",
                             "k65"));
  const SequenceNumber flushed_seq = db_->GetLatestSequenceNumber();
  ASSERT_OK(Flush());
  ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(&meta);
  ASSERT_EQ(1, meta.levels[0].files.size());
  ASSERT_OK(db_->CompactFiles(CompactionOptions(),
                              {meta.levels[0].files[0].name}, 1));
  db_->ReleaseSnapshot(snapshot);
  ASSERT_NO_FATAL_FAILURE(AssertLastL1FileStartsAtRangeTombstone(
      db_->DefaultColumnFamily(), "k61", flushed_seq));

  // A new DB, whose last sequence number is below S.
  ColumnFamilyHandle* cfh = nullptr;
  ASSERT_NO_FATAL_FAILURE(ExportAndImportDefault(
      options,
      [&]() {
        options.statistics = CreateDBStatistics();
        Reset(options);
        ASSERT_LT(db_->GetLatestSequenceNumber(), flushed_seq);
      },
      &cfh));
  ASSERT_NO_FATAL_FAILURE(
      AssertLastL1FileStartsAtRangeTombstone(cfh, "k61", flushed_seq));
  ASSERT_EQ(flushed_seq, db_->GetLatestSequenceNumber());

  std::vector<std::string> expected = {"k65", "k60"};
  auto reverse_scan = [&]() {
    std::vector<std::string> keys;
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions(), cfh));
    for (iter->SeekToLast(); iter->Valid(); iter->Prev()) {
      keys.push_back(iter->key().ToString());
    }
    EXPECT_OK(iter->status());
    return keys;
  };
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(0, Inserted(options));
  ASSERT_EQ(1, Discarded(options));
  ASSERT_EQ(3, dropped_keys_added_);
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(0, Inserted(options));

  // A key in the mutable memtable, so that the memtable is a child of
  // MergingIterator in the next scans. The write also raises the read sequence
  // number above S, so the next scan converts [k61, k65).
  ASSERT_OK(db_->Put(WriteOptions(), cfh, "k3", "v"));
  expected.emplace_back("k3");
  ASSERT_EQ(expected, reverse_scan());
  ASSERT_EQ(1, Inserted(options));
  ASSERT_EQ(expected, reverse_scan());
}

// Random Put, Merge, Delete, DeleteRange, memtable switches, flushes and
// scans. Every scan must match an in-memory model of the expected data,
// including scans at older snapshots, with prefix_same_as_start and with an
// upper bound.
TEST_F(DBRangeDelDroppedKeyConversionTest, MatchesModelRandom) {
  const uint32_t seed = static_cast<uint32_t>(
      std::chrono::system_clock::now().time_since_epoch().count());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);

  Options options = ConversionOptions(/*threshold=*/4);
  options.prefix_extractor.reset(NewFixedPrefixTransform(3));
  options.merge_operator = MergeOperators::CreateStringAppendOperator();
  // A small value makes DBIter reseek while it skips older versions.
  options.max_sequential_skip_in_iterations = rnd.OneIn(2) ? 2 : 8;
  // Head marks are off by default. Half of the runs turn them on, so that
  // dropped keys also combine with seeks that a mark moves.
  const bool head_marks = rnd.OneIn(2);
  SCOPED_TRACE("head_marks=" + std::to_string(head_marks));
  options.range_conversion_head_marks = head_marks;
  Reset(options);
  // Counts the seeks that a mark moved. The fixture's TearDown() clears this
  // callback.
  int mark_seeks = 0;
  SyncPoint::GetInstance()->SetCallBack("MergingIterator::SeekOverHeadMark",
                                        [&](void*) { ++mark_seeks; });
  SyncPoint::GetInstance()->SetCallBack(
      "MergingIterator::SeekForPrevOverHeadMark", [&](void*) { ++mark_seeks; });

  using Model = std::map<std::string, std::string>;
  Model model;
  std::vector<std::pair<const Snapshot*, Model>> snapshots;
  // Keys k0000..k0299 use the prefixes "k00", "k01" and "k02".
  const int kNumKeys = 300;
  const int kNumOps = 4000;
  int memtables_in_imm = 0;

  for (int op = 0; op < kNumOps; ++op) {
    const uint32_t r = rnd.Uniform(100);
    if (r < 30) {
      const int k = static_cast<int>(rnd.Uniform(kNumKeys));
      const std::string v = "v" + std::to_string(op);
      ASSERT_OK(Put(ConvKey(k), v));
      model[ConvKey(k)] = v;
    } else if (r < 35) {
      // StringAppend joins operands with ",".
      const int k = static_cast<int>(rnd.Uniform(kNumKeys));
      const std::string v = "m" + std::to_string(op);
      ASSERT_OK(Merge(ConvKey(k), v));
      auto it = model.find(ConvKey(k));
      model[ConvKey(k)] = it == model.end() ? v : it->second + "," + v;
    } else if (r < 70) {
      // Deletes come in short runs, so that conversion runs form.
      const int k = static_cast<int>(rnd.Uniform(kNumKeys));
      const int len = 1 + static_cast<int>(rnd.Uniform(12));
      for (int i = k; i < std::min(k + len, kNumKeys); ++i) {
        ASSERT_OK(Delete(ConvKey(i)));
        model.erase(ConvKey(i));
      }
    } else if (r < 74) {
      const int k = static_cast<int>(rnd.Uniform(kNumKeys));
      const int len = 1 + static_cast<int>(rnd.Uniform(30));
      const int end = std::min(k + len, kNumKeys);
      ASSERT_OK(db_->DeleteRange(WriteOptions(), db_->DefaultColumnFamily(),
                                 ConvKey(k), ConvKey(end)));
      model.erase(model.lower_bound(ConvKey(k)),
                  model.lower_bound(ConvKey(end)));
    } else if (r < 77) {
      if (memtables_in_imm < 8) {
        ASSERT_OK(dbfull()->TEST_SwitchMemtable());
        ++memtables_in_imm;
      }
    } else if (r < 78) {
      ASSERT_OK(Flush());
      memtables_in_imm = 0;
    } else if (r < 80) {
      if (snapshots.size() < 4) {
        snapshots.emplace_back(db_->GetSnapshot(), model);
      } else {
        const size_t idx = rnd.Uniform(static_cast<int>(snapshots.size()));
        db_->ReleaseSnapshot(snapshots[idx].first);
        snapshots.erase(snapshots.begin() + idx);
      }
    } else {
      // Scan: pick a snapshot, a mode and a start key.
      ReadOptions ro;
      const Model* expected = &model;
      if (!snapshots.empty() && rnd.OneIn(3)) {
        const size_t idx = rnd.Uniform(static_cast<int>(snapshots.size()));
        ro.snapshot = snapshots[idx].first;
        expected = &snapshots[idx].second;
      }
      if (rnd.OneIn(4)) {
        RandomWalk(ro, *expected, &rnd);
        continue;
      }
      const int start = static_cast<int>(rnd.Uniform(kNumKeys));
      const std::string start_key = ConvKey(start);
      std::string upper_key;
      Slice upper;
      const uint32_t mode = rnd.Uniform(3);
      if (mode == 0) {
        ro.total_order_seek = true;
      } else if (mode == 1) {
        ro.total_order_seek = true;
        upper_key = ConvKey(start + 1 + static_cast<int>(rnd.Uniform(60)));
        upper = upper_key;
        ro.iterate_upper_bound = &upper;
      } else {
        ro.prefix_same_as_start = true;
      }
      const std::string prefix = start_key.substr(0, 3);
      std::vector<std::pair<std::string, std::string>> want;
      for (auto it = expected->lower_bound(start_key); it != expected->end();
           ++it) {
        if (mode == 1 && it->first >= upper_key) {
          break;
        }
        if (mode == 2 && it->first.compare(0, 3, prefix) != 0) {
          break;
        }
        want.emplace_back(it->first, it->second);
      }
      // Partial scans (a short limit) also exercise conversions that end at a
      // live key in the middle of the data.
      const size_t limit = rnd.OneIn(2) ? want.size() : rnd.Uniform(8);
      std::unique_ptr<Iterator> iter(db_->NewIterator(ro));
      size_t n = 0;
      for (iter->Seek(start_key); iter->Valid() && n < limit; iter->Next()) {
        ASSERT_LT(n, want.size()) << "extra key " << iter->key().ToString();
        ASSERT_EQ(iter->key().ToString(), want[n].first) << "op=" << op;
        ASSERT_EQ(iter->value().ToString(), want[n].second) << "op=" << op;
        ++n;
      }
      ASSERT_OK(iter->status());
      if (n < limit) {
        ASSERT_EQ(n, want.size()) << "missing keys, op=" << op;
      }
    }
  }
  for (auto& snap : snapshots) {
    db_->ReleaseSnapshot(snap.first);
  }
  // A final full forward scan, and a check of every key with Get.
  ReadOptions total_order;
  total_order.total_order_seek = true;
  const std::vector<std::pair<std::string, std::string>> want_all(model.begin(),
                                                                  model.end());
  ASSERT_EQ(ScanAll("", total_order), want_all);
  for (int k = 0; k < kNumKeys; ++k) {
    auto it = model.find(ConvKey(k));
    ASSERT_EQ(Get(ConvKey(k)), it == model.end() ? "NOT_FOUND" : it->second);
  }
  ASSERT_GT(Inserted(options), 0);
  ASSERT_GT(dropped_keys_added_, 0);
  if (head_marks) {
    ASSERT_GT(mark_seeks, 0);
  } else {
    ASSERT_EQ(mark_seeks, 0);
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
