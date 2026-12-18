//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/lsm_edit.h"

#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "db/db_test_util.h"
#include "rocksdb/io_status.h"
#include "rocksdb/sst_file_writer.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {

class LsmEditTest : public DBTestBase {
 public:
  LsmEditTest() : DBTestBase("lsm_edit_test", /*env_do_fsync=*/true) {
    input_dir_ = dbname_ + "_inputs";
    EXPECT_OK(DestroyDir(env_, input_dir_));
    EXPECT_OK(env_->CreateDir(input_dir_));
  }

  ~LsmEditTest() override { EXPECT_OK(DestroyDir(env_, input_dir_)); }

  void SetUp() override {
    DBTestBase::SetUp();
    options_ = CurrentOptions();
    options_.disable_auto_compactions = true;
    options_.level_compaction_dynamic_level_bytes = false;
    Reopen(options_);
  }

  LsmEditFile MakeFile(const std::string& name, int level,
                       const std::vector<std::pair<Slice, Slice>>& entries) {
    std::string path = input_dir_ + "/" + name + ".sst";
    SstFileWriter writer(EnvOptions(), options_);
    EXPECT_OK(writer.Open(path));
    for (const auto& [key, value] : entries) {
      EXPECT_OK(writer.Put(key, value));
    }
    EXPECT_OK(writer.Finish());
    return {path, level};
  }

  LsmEditFile MakeFile(const std::string& name, int level, const Slice& key,
                       const Slice& value) {
    return MakeFile(name, level, {{key, value}});
  }

  LsmEdit ExplicitEdit() {
    LsmEdit edit;
    edit.column_family = db_->DefaultColumnFamily();
    return edit;
  }

  LsmEdit RangeEdit(const Slice& start, const Slice& limit) {
    LsmEdit edit = ExplicitEdit();
    edit.deletion_mode = LsmEditDeletionMode::kFilesInRange;
    edit.range = RangeOpt(start, limit);
    return edit;
  }

  Status AddAtLevel(const std::string& name, int level, const Slice& value) {
    LsmEdit edit = ExplicitEdit();
    edit.add_files = {MakeFile(name, level, "m1", value)};
    return db_->ApplyLsmEdit(LsmEditOptions{}, {edit});
  }

  LiveFileMetaData FileAtLevel(int level) {
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    for (const LiveFileMetaData& file : files) {
      if (file.level == level) {
        return file;
      }
    }
    ADD_FAILURE() << "No live SST at level " << level;
    return {};
  }

  Options options_;
  std::string input_dir_;
};

TEST_F(LsmEditTest, DefaultEditAddsIntoHoleWithoutRemovingFiles) {
  LsmEdit seed = ExplicitEdit();
  seed.add_files = {MakeFile("outside", 6, {{"a", "left"}, {"z", "right"}})};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {seed}));
  const uint64_t original = FileAtLevel(6).file_number;

  LsmEdit edit = ExplicitEdit();
  ASSERT_EQ(Status::kInvalidArgument,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  edit.add_files = {MakeFile("inside", 5, "m1", "new")};
  edit.deletion_mode = LsmEditDeletionMode::kFilesInRange;
  ASSERT_EQ(Status::kInvalidArgument,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ(original, FileAtLevel(6).file_number);

  LsmEdit add_only = ExplicitEdit();
  add_only.add_files = edit.add_files;
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {add_only}));
  ASSERT_EQ(original, FileAtLevel(6).file_number);
  ASSERT_EQ("left", Get("a"));
  ASSERT_EQ("new", Get("m1"));
  ASSERT_EQ("right", Get("z"));
}

TEST_F(LsmEditTest, SequencesOrderMultipleInputsIncludingL0) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("shallow", 0, "m1", "new"),
                    MakeFile("deep", 5, "m1", "old")};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_GT(FileAtLevel(0).smallest_seqno, FileAtLevel(5).largest_seqno);
  ASSERT_EQ("new", Get("m1"));

  edit.add_files = {MakeFile("overlap", 0, "m1", "rejected")};
  ASSERT_EQ(Status::kInvalidArgument,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, PlacesUnsortedInputsWithMultipleOverlaps) {
  ASSERT_OK(Put("zz", "existing"));
  ASSERT_OK(Flush());
  const SequenceNumber before = db_->GetLatestSequenceNumber();
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {
      MakeFile("upper_right", 2, {{"m", "upper"}, {"r", "upper"}}),
      MakeFile("lower_right", 5, {{"q", "lower"}, {"t", "lower"}}),
      MakeFile("lower_disjoint", 5, "v", "lower"),
      MakeFile("upper_left", 2, {{"a", "upper"}, {"b", "upper"}}),
      MakeFile("lower_wide", 5, {{"b", "lower"}, {"m", "lower"}}),
  };
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("upper", Get("b"));
  ASSERT_EQ("upper", Get("m"));
  ASSERT_EQ("lower", Get("q"));
  ASSERT_EQ("lower", Get("v"));
  std::vector<LiveFileMetaData> files;
  db_->GetLiveFilesMetaData(&files);
  ASSERT_EQ(6, files.size());
  for (const LiveFileMetaData& file : files) {
    SCOPED_TRACE(file.smallestkey);
    if (file.level == 5 && file.smallestkey != "v") {
      EXPECT_EQ(0, file.largest_seqno);
    } else if (file.level != 0) {
      EXPECT_GT(file.smallest_seqno, before);
    }
  }
}

TEST_F(LsmEditTest, RejectsSameLevelInputOverlapAtPrepare) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("right", 0, {{"d", "right"}, {"f", "right"}}),
                    MakeFile("left", 0, {{"a", "left"}, {"d", "left"}})};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_EQ(Status::kInvalidArgument,
            db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle).code());
  ASSERT_EQ(nullptr, handle);
  ASSERT_EQ(0, NumTableFilesAtLevel(0));
}

TEST_F(LsmEditTest, AssignsSequenceInsideGapAndReopens) {
  ASSERT_OK(AddAtLevel("lower", 5, "old"));
  ASSERT_OK(Put("unrelated", "advance sequence"));
  ASSERT_OK(Flush());
  ASSERT_OK(AddAtLevel("upper", 1, "newer"));
  const SequenceNumber lower = FileAtLevel(5).largest_seqno;
  const SequenceNumber upper = FileAtLevel(1).smallest_seqno;
  ASSERT_GT(upper, lower + 1);

  ASSERT_OK(AddAtLevel("middle", 2, "middle"));
  const LiveFileMetaData middle = FileAtLevel(2);
  ASSERT_EQ(middle.smallest_seqno, middle.largest_seqno);
  ASSERT_LT(lower, middle.smallest_seqno);
  ASSERT_LT(middle.largest_seqno, upper);
  ASSERT_EQ("newer", Get("m1"));

  LsmEdit remove = ExplicitEdit();
  remove.delete_files = {{1, FileAtLevel(1).file_number}};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {remove}));
  ASSERT_EQ("middle", Get("m1"));
  Reopen(options_);
  ASSERT_EQ("middle", Get("m1"));
  std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions{}));
  iter->Seek("m1");
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ("middle", iter->value().ToString());
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_OK(db_->CompactRange(CompactRangeOptions{}, nullptr, nullptr));
  ASSERT_EQ("middle", Get("m1"));
}

TEST_F(LsmEditTest, RejectsWhenNoSequenceFits) {
  ASSERT_OK(AddAtLevel("lower", 5, "old"));
  ASSERT_OK(AddAtLevel("upper", 1, "newer"));
  ASSERT_EQ(FileAtLevel(5).largest_seqno + 1, FileAtLevel(1).smallest_seqno);
  ASSERT_EQ(Status::kInvalidArgument, AddAtLevel("middle", 2, "middle").code());
  ASSERT_EQ(0, NumTableFilesAtLevel(2));
  ASSERT_EQ("newer", Get("m1"));
}

TEST_F(LsmEditTest, ReplacesCoveredFilesAndRejectsStraddler) {
  ASSERT_OK(AddAtLevel("lower", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("replacement", 2, "m2", "replacement")};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("NOT_FOUND", Get("m1"));
  ASSERT_EQ("replacement", Get("m2"));
  ASSERT_EQ(0, NumTableFilesAtLevel(5));

  ASSERT_OK(Put("a", "left"));
  ASSERT_OK(Put("z", "right"));
  ASSERT_OK(Flush());
  edit.add_files.clear();
  ASSERT_EQ(Status::kInvalidArgument,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ("replacement", Get("m2"));
  ASSERT_EQ("left", Get("a"));
  ASSERT_EQ("right", Get("z"));
}

TEST_F(LsmEditTest, PreparedRangeDeleteIgnoresFlushAtExclusiveLimit) {
  ASSERT_OK(AddAtLevel("inside", 5, "remove"));
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(
      db_->PrepareLsmEdit(LsmEditOptions{}, {RangeEdit("m", "n")}, &handle));
  ASSERT_OK(Put("n", "keep"));
  ASSERT_OK(Flush());
  ASSERT_OK(db_->CommitFileIngestionHandle(std::move(handle)));
  ASSERT_EQ("NOT_FOUND", Get("m1"));
  ASSERT_EQ("keep", Get("n"));
}

TEST_F(LsmEditTest, PreparedRangeReplacementRejectsInRangeFlush) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("replacement", 5, "m3", "replacement")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  ASSERT_OK(Put("m2", "concurrent write"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());
  ASSERT_EQ("old", Get("m1"));
  ASSERT_EQ("concurrent write", Get("m2"));
  ASSERT_EQ("NOT_FOUND", Get("m3"));
}

TEST_F(LsmEditTest, PreparedRangeDeleteRetriesOnNewStraddler) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  const LsmEdit edit = RangeEdit("m", "n");
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  ASSERT_OK(Put("a", "outside"));
  ASSERT_OK(Put("m2", "inside"));
  ASSERT_OK(Flush());
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());
  ASSERT_EQ(Status::kInvalidArgument,
            db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle).code());
  ASSERT_EQ("outside", Get("a"));
  ASSERT_EQ("old", Get("m1"));
  ASSERT_EQ("inside", Get("m2"));
}

TEST_F(LsmEditTest, PreparedRangeDeleteRetriesWhenFileDisappears) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  const LsmEdit edit = RangeEdit("m", "n");
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  LsmEdit remove = ExplicitEdit();
  remove.delete_files = {{5, FileAtLevel(5).file_number}};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {remove}));
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());
  ASSERT_EQ("NOT_FOUND", Get("m1"));
}

TEST_F(LsmEditTest, PreparedEditRetriesOnNewTargetLevelOverlap) {
  ASSERT_OK(AddAtLevel("source", 1, "old"));
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  ASSERT_OK(db_->CompactFiles(CompactionOptions{}, {FileAtLevel(1).name}, 2));
  ASSERT_EQ(1, NumTableFilesAtLevel(2));
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());
  ASSERT_EQ(Status::kInvalidArgument,
            db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle).code());
  ASSERT_EQ("old", Get("m1"));

  edit.delete_files = {{2, FileAtLevel(2).file_number}};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, PreparedEditRetriesOnCompactionAcrossTargetLevel) {
  ASSERT_OK(AddAtLevel("source", 1, "live"));
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "imported")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  ASSERT_OK(db_->CompactFiles(CompactionOptions{}, {FileAtLevel(1).name}, 3));
  ASSERT_EQ(1, NumTableFilesAtLevel(3));
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());
  ASSERT_EQ(0, NumTableFilesAtLevel(2));
  ASSERT_EQ("live", Get("m1"));
  Reopen(options_);
  ASSERT_EQ("live", Get("m1"));
}

TEST_F(LsmEditTest, MaintenanceWindowWithDefaultCompactionOptions) {
  options_ = Options();
  options_.env = env_;
  options_.create_if_missing = true;
  ASSERT_FALSE(options_.disable_auto_compactions);
  ASSERT_TRUE(options_.level_compaction_dynamic_level_bytes);
  Reopen(options_);

  // A maintenance window has no application writers. Flush before pausing
  // because flushing needs a background thread.
  for (int i = 0; i < options_.level0_file_num_compaction_trigger; ++i) {
    ASSERT_OK(Put("outside" + std::to_string(i), "keep"));
    ASSERT_OK(Flush());
  }
  ASSERT_OK(db_->PauseBackgroundWork());
  const Status installed = AddAtLevel("maintenance", 2, "new");
  const Status resumed = db_->ContinueBackgroundWork();
  ASSERT_OK(installed);
  ASSERT_OK(resumed);
  ASSERT_EQ("new", Get("m1"));
  ASSERT_EQ("keep", Get("outside0"));
}

TEST_F(LsmEditTest, RejectsDuplicateDeletionAtDifferentLevels) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  const uint64_t number = FileAtLevel(5).file_number;
  LsmEdit edit = ExplicitEdit();
  edit.delete_files = {{5, number}, {4, number}};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_EQ(Status::kInvalidArgument,
            db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle).code());
  ASSERT_EQ(nullptr, handle);
  ASSERT_EQ("old", Get("m1"));
}

TEST_F(LsmEditTest, ExplicitDeletionCanRevealOlderValue) {
  ASSERT_OK(AddAtLevel("lower", 5, "old"));
  ASSERT_OK(AddAtLevel("upper", 2, "new"));
  ASSERT_EQ("new", Get("m1"));

  LsmEdit edit = ExplicitEdit();
  edit.delete_files = {{3, FileAtLevel(2).file_number}};
  ASSERT_EQ(Status::kTryAgain,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ("new", Get("m1"));

  edit.delete_files.front().level = 2;
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("old", Get("m1"));
  ASSERT_EQ(Status::kTryAgain,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ("old", Get("m1"));
}

TEST_F(LsmEditTest, DefaultEditCanExposeGapSequenceToExistingSnapshot) {
  LsmEdit seed = ExplicitEdit();
  seed.add_files = {MakeFile("lower", 5, {{"m1", "old"}, {"m3", "old"}})};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {seed}));
  ASSERT_OK(Put("unrelated", "advance sequence"));
  ASSERT_OK(Flush());
  seed.add_files = {MakeFile("upper", 1, {{"m1", "new"}, {"m3", "new"}})};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {seed}));

  ManagedSnapshot snapshot(db_.get());
  ASSERT_NE(nullptr, snapshot.snapshot());
  ASSERT_EQ("NOT_FOUND", Get("m2", snapshot.snapshot()));
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("gap", 2, "m2", "imported")};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_LT(FileAtLevel(5).largest_seqno, FileAtLevel(2).smallest_seqno);
  ASSERT_LT(FileAtLevel(2).largest_seqno, FileAtLevel(1).smallest_seqno);
  ASSERT_EQ("imported", Get("m2", snapshot.snapshot()));
}

TEST_F(LsmEditTest, DefaultReplacementCanHideDataFromExistingSnapshot) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  ManagedSnapshot snapshot(db_.get());
  ASSERT_NE(nullptr, snapshot.snapshot());
  ASSERT_EQ("old", Get("m1", snapshot.snapshot()));

  LsmEdit replace = RangeEdit("m", "n");
  replace.add_files = {MakeFile("replacement", 5, "m1", "new")};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {replace}));
  ASSERT_EQ("new", Get("m1"));
  ASSERT_EQ("NOT_FOUND", Get("m1", snapshot.snapshot()));
}

TEST_F(LsmEditTest, WriteConflictSnapshotRejectsDefaultEdit) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  {
    ManagedSnapshot snapshot(db_.get(),
                             dbfull()->GetSnapshotForWriteConflictBoundary());
    ASSERT_NE(nullptr, snapshot.snapshot());
    ASSERT_EQ(Status::kTryAgain,
              db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
    ASSERT_EQ("NOT_FOUND", Get("m1", snapshot.snapshot()));
  }
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, PreparedEditRejectsSnapshotAndCanRetry) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("new", 2, "m1", "new")};
  LsmEditOptions options;
  options.snapshot_consistency = true;
  std::unique_ptr<FileIngestionHandle> handle;
  {
    ManagedSnapshot snapshot(db_.get());
    ASSERT_NE(nullptr, snapshot.snapshot());
    ASSERT_OK(db_->PrepareLsmEdit(options, {edit}, &handle));
    EXPECT_EQ("old", Get("m1"));
    const Status rejected = db_->CommitFileIngestionHandle(std::move(handle));
    EXPECT_EQ("old", Get("m1", snapshot.snapshot()));
    ASSERT_EQ(Status::kTryAgain, rejected.code());
  }
  ASSERT_EQ("old", Get("m1"));
  ASSERT_OK(db_->PrepareLsmEdit(options, {edit}, &handle));
  ASSERT_EQ(Status::kAborted, db_->Close().code());
  ASSERT_OK(db_->CommitFileIngestionHandle(std::move(handle)));
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, RacingSnapshotSeesInstalledLayout) {
  ASSERT_OK(AddAtLevel("existing", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("new", 5, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));

  const Snapshot* snapshot = nullptr;
  bool retried_with_db_mutex = false;
  std::thread reader;
  SyncPoint* sync = SyncPoint::GetInstance();
  sync->LoadDependency(
      {{"LsmEditTest::SnapshotRequested", "LsmEditTest::ResumeManifestWrite"}});
  sync->SetCallBack("ShardedSnapshotList::New:Wait", [&](void*) {
    retried_with_db_mutex = true;
    TEST_SYNC_POINT("LsmEditTest::SnapshotRequested");
  });
  sync->SetCallBack("VersionSet::LogAndApply:WriteManifest", [&](void*) {
    reader = std::thread([&]() {
      snapshot = db_->GetSnapshot();
      if (!retried_with_db_mutex) {
        TEST_SYNC_POINT("LsmEditTest::SnapshotRequested");
      }
    });
    TEST_SYNC_POINT("LsmEditTest::ResumeManifestWrite");
  });
  sync->EnableProcessing();
  const Status installed = db_->CommitFileIngestionHandle(std::move(handle));
  if (reader.joinable()) {
    reader.join();
  }
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  sync->LoadDependency({});

  ASSERT_NE(nullptr, snapshot);
  ManagedSnapshot snapshot_guard(db_.get(), snapshot);
  ASSERT_OK(installed);
  ASSERT_TRUE(retried_with_db_mutex);
  ASSERT_EQ("new", Get("m1", snapshot));
  ASSERT_OK(Put("m1", "later"));
  ASSERT_EQ("later", Get("m1"));
  ASSERT_EQ("new", Get("m1", snapshot));
}

TEST_F(LsmEditTest, ActiveCompactionRejectsPreparedEdit) {
  ASSERT_OK(Put("source", "value"));
  ASSERT_OK(Flush());
  const auto source = FileAtLevel(0);
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));

  bool called = false;
  SyncPoint::GetInstance()->SetCallBack("CompactFilesImpl:0", [&](void*) {
    called = true;
    EXPECT_EQ(Status::kTryAgain,
              db_->CommitFileIngestionHandle(std::move(handle)).code());
    EXPECT_EQ("NOT_FOUND", Get("m1"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  const Status s = db_->CompactFiles(CompactionOptions{}, {source.name}, 1);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_OK(s);
  ASSERT_TRUE(called);
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, IteratorBatchUsesOneLayoutAcrossDeleteOnlyEdit) {
  for (bool explicit_snapshot : {false, true}) {
    SCOPED_TRACE(explicit_snapshot);
    ASSERT_OK(
        AddAtLevel(explicit_snapshot ? "explicit" : "implicit", 5, "old"));
    LsmEdit edit = ExplicitEdit();
    edit.delete_files = {{5, FileAtLevel(5).file_number}};
    const SequenceNumber before = db_->GetLatestSequenceNumber();
    ManagedSnapshot snapshot(db_.get(),
                             explicit_snapshot ? db_->GetSnapshot() : nullptr);
    ReadOptions read_options;
    read_options.snapshot = snapshot.snapshot();
    if (explicit_snapshot) {
      ASSERT_NE(nullptr, read_options.snapshot);
    }
    bool edited = false;
    SyncPoint* sync = SyncPoint::GetInstance();
    const char* first_ref = explicit_snapshot
                                ? "DBImpl::MultiCFSnapshot::SingleCFAfterRefSV"
                                : "DBImpl::MultiCFSnapshot::AfterRefSV";
    sync->SetCallBack(first_ref, [&](void*) {
      if (!edited) {
        edited = true;
        EXPECT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
      }
    });
    sync->EnableProcessing();
    ColumnFamilyHandle* cf = db_->DefaultColumnFamily();
    std::vector<Iterator*> raw_iterators;
    const Status s = db_->NewIterators(read_options, {cf, cf}, &raw_iterators);
    sync->DisableProcessing();
    sync->ClearAllCallBacks();

    std::vector<std::unique_ptr<Iterator>> iterators;
    for (Iterator* iter : raw_iterators) {
      iterators.emplace_back(iter);
    }
    ASSERT_OK(s);
    ASSERT_TRUE(edited);
    ASSERT_EQ(before, db_->GetLatestSequenceNumber());
    ASSERT_EQ(2, iterators.size());
    for (const std::unique_ptr<Iterator>& iter : iterators) {
      iter->SeekToFirst();
      if (explicit_snapshot) {
        ASSERT_TRUE(iter->Valid());
        ASSERT_EQ("old", iter->value().ToString());
      } else {
        ASSERT_FALSE(iter->Valid());
      }
      ASSERT_OK(iter->status());
    }
    // A subsequent call can see the edit even with the same snapshot.
    ASSERT_EQ("NOT_FOUND", Get("m1", read_options.snapshot));
  }
}

TEST_F(LsmEditTest, PinnedReadDoesNotSeePostEditWrites) {
  ASSERT_OK(AddAtLevel("original", 5, "old"));
  LsmEdit replace = RangeEdit("m", "n");
  replace.add_files = {MakeFile("replacement", 5, "m1", "new")};
  bool called = false;
  SyncPoint::GetInstance()->SetCallBack("DBImpl::NewIterator:1", [&](void*) {
    called = true;
    EXPECT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {replace}));
    EXPECT_OK(Put("post-edit", "write"));
  });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<Iterator> old_view(db_->NewIterator(ReadOptions{}));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  ASSERT_TRUE(called);
  old_view->SeekToFirst();
  ASSERT_TRUE(old_view->Valid());
  ASSERT_EQ("m1", old_view->key().ToString());
  ASSERT_EQ("old", old_view->value().ToString());
  old_view->Next();
  ASSERT_FALSE(old_view->Valid());
  ASSERT_OK(old_view->status());
  ASSERT_EQ("new", Get("m1"));
  ASSERT_EQ("write", Get("post-edit"));
}

TEST_F(LsmEditTest, LockedWALRejectsCommit) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  ASSERT_OK(db_->LockWAL());
  const Status rejected = db_->CommitFileIngestionHandle(std::move(handle));
  ASSERT_OK(db_->UnlockWAL());
  ASSERT_EQ(Status::kTryAgain, rejected.code());
  ASSERT_EQ("NOT_FOUND", Get("m1"));
}

TEST_F(LsmEditTest, WriteStallReturnsTryAgain) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  dbfull()->TEST_BeginWriteStall();
  const Status rejected = db_->CommitFileIngestionHandle(std::move(handle));
  dbfull()->TEST_EndWriteStall();
  ASSERT_EQ(Status::kTryAgain, rejected.code());
  ASSERT_EQ("NOT_FOUND", Get("m1"));
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
}

TEST_F(LsmEditTest, AbortPreparedEditAllowsClose) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  const std::vector<SstFileMetaData> staged = handle->GetPreparedFiles();
  ASSERT_EQ(1, staged.size());
  const std::string path =
      staged.front().directory + "/" + staged.front().relative_filename;
  ASSERT_OK(env_->FileExists(path));
  ASSERT_OK(handle->Abort());
  ASSERT_EQ(Status::kNotFound, env_->FileExists(path).code());
  ASSERT_OK(env_->FileExists(edit.add_files.front().path));
  ASSERT_OK(db_->Close());
}

TEST_F(LsmEditTest, RejectedPrepareDoesNotPinClose) {
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  ColumnFamilyHandle* other = nullptr;
  ASSERT_OK(
      db_->CreateColumnFamily(ColumnFamilyOptions(options_), "other", &other));
  std::unique_ptr<FileIngestionHandle> handle;
  EXPECT_EQ(Status::kNotSupported,
            db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle).code());
  EXPECT_EQ(nullptr, handle);
  ASSERT_OK(db_->DestroyColumnFamilyHandle(other));
  ASSERT_OK(db_->Close());
}

TEST_F(LsmEditTest, PreservesDbGeneratedSequencesAndRejectsTies) {
  const std::string source_path = input_dir_ + "/source";
  std::unique_ptr<DB> source;
  ASSERT_OK(DB::Open(options_, source_path, &source));
  ASSERT_OK(source->Put(WriteOptions{}, "m1", "preserved"));
  ASSERT_OK(source->Flush(FlushOptions{}));
  std::vector<LiveFileMetaData> files;
  source->GetLiveFilesMetaData(&files);
  ASSERT_EQ(1, files.size());
  const std::string sst =
      files.front().directory + "/" + files.front().relative_filename;
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {{sst, 5}};
  ASSERT_OK(db_->ApplyLsmEdit(LsmEditOptions{}, {edit}));
  ASSERT_EQ(files.front().largest_seqno, FileAtLevel(5).largest_seqno);
  ASSERT_EQ("preserved", Get("m1"));

  edit.add_files.front().level = 2;
  ASSERT_EQ(Status::kInvalidArgument,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ(0, NumTableFilesAtLevel(2));
  ASSERT_EQ("preserved", Get("m1"));
  ASSERT_OK(source->Close());
  Reopen(options_);
  ASSERT_EQ("preserved", Get("m1"));
  ASSERT_OK(Put("m1", "later"));
  ASSERT_EQ("later", Get("m1"));
}

TEST_F(LsmEditTest, FailedManifestInstallLeavesOldLayout) {
  ASSERT_OK(AddAtLevel("old", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  env_->manifest_write_error_.store(true);
  const Status s = db_->CommitFileIngestionHandle(std::move(handle));
  env_->manifest_write_error_.store(false);
  ASSERT_EQ(Status::kIOError, s.code());
  ASSERT_EQ("old", Get("m1"));
  ASSERT_EQ(0, NumTableFilesAtLevel(2));
  Reopen(options_);
  ASSERT_EQ("old", Get("m1"));
  ASSERT_EQ(0, NumTableFilesAtLevel(2));
}

TEST_F(LsmEditTest, SyncedManifestErrorKeepsStagedSstForRecovery) {
  ASSERT_OK(AddAtLevel("old", 5, "old"));
  LsmEdit edit = RangeEdit("m", "n");
  edit.add_files = {MakeFile("incoming", 2, "m1", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));
  const std::vector<SstFileMetaData> staged = handle->GetPreparedFiles();
  ASSERT_EQ(1, staged.size());
  const std::string path =
      staged.front().directory + "/" + staged.front().relative_filename;

  // Fail the status after syncing the edit to the active MANIFEST, not the
  // write itself. Recovery can already see the MANIFEST record.
  SyncPoint* sync = SyncPoint::GetInstance();
  sync->SetCallBack("VersionSet::ProcessManifestWrites:AfterSyncManifest",
                    [](void* arg) {
                      auto* status = static_cast<IOStatus*>(arg);
                      EXPECT_OK(*status);
                      *status = IOStatus::IOError("Injected after sync");
                    });
  sync->EnableProcessing();
  const Status s = db_->CommitFileIngestionHandle(std::move(handle));
  sync->DisableProcessing();
  sync->ClearAllCallBacks();
  ASSERT_EQ(Status::kIOError, s.code());
  ASSERT_OK(env_->FileExists(path));
  Reopen(options_);
  ASSERT_EQ("new", Get("m1"));
}

TEST_F(LsmEditTest, RejectsInsertingBelowPersistedRangeConversion) {
  ASSERT_OK(Put("z", "keep"));
  ASSERT_OK(Flush());
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {MakeFile("incoming", 5, "b", "new")};
  std::unique_ptr<FileIngestionHandle> handle;
  ASSERT_OK(db_->PrepareLsmEdit(LsmEditOptions{}, {edit}, &handle));

  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "2"}}));
  ASSERT_EQ(Status::kNotSupported,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_OK(Delete("a"));
  ASSERT_OK(Delete("c"));
  {
    std::unique_ptr<Iterator> iter(db_->NewIterator(ReadOptions{}));
    iter->SeekToFirst();
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ("z", iter->key().ToString());
    ASSERT_OK(iter->status());
  }
  ASSERT_OK(Flush());
  TablePropertiesCollection properties;
  ASSERT_OK(db_->GetPropertiesOfAllTables(&properties));
  uint64_t range_deletions = 0;
  for (const auto& entry : properties) {
    range_deletions += entry.second->num_range_deletions;
  }
  ASSERT_GT(range_deletions, 0);
  ASSERT_OK(db_->SetOptions({{"min_tombstones_for_range_conversion", "0"}}));
  ASSERT_EQ(Status::kTryAgain,
            db_->CommitFileIngestionHandle(std::move(handle)).code());

  Reopen(options_);
  edit.column_family = db_->DefaultColumnFamily();
  ASSERT_EQ(Status::kNotSupported,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_EQ("NOT_FOUND", Get("b"));
  ASSERT_EQ("keep", Get("z"));
}

TEST_F(LsmEditTest, RejectsRangeTombstoneInput) {
  const std::string path = input_dir_ + "/range.sst";
  SstFileWriter writer(EnvOptions(), options_);
  ASSERT_OK(writer.Open(path));
  ASSERT_OK(writer.DeleteRange("a", "z"));
  ASSERT_OK(writer.Finish());
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {{path, 5}};
  ASSERT_EQ(Status::kNotSupported,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
}

TEST_F(LsmEditTest, RejectsMergeAndSingleDeleteInputs) {
  const std::string merge_path = input_dir_ + "/merge.sst";
  SstFileWriter writer(EnvOptions(), options_);
  ASSERT_OK(writer.Open(merge_path));
  ASSERT_OK(writer.Merge("m1", "operand"));
  ASSERT_OK(writer.Finish());
  LsmEdit edit = ExplicitEdit();
  edit.add_files = {{merge_path, 5}};
  ASSERT_EQ(Status::kNotSupported,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());

  std::unique_ptr<DB> source;
  ASSERT_OK(DB::Open(options_, input_dir_ + "/source", &source));
  ASSERT_OK(source->Put(WriteOptions{}, "m1", "value"));
  ASSERT_OK(source->Flush(FlushOptions{}));
  ASSERT_OK(source->SingleDelete(WriteOptions{}, "m1"));
  ASSERT_OK(source->Flush(FlushOptions{}));
  std::vector<LiveFileMetaData> files;
  source->GetLiveFilesMetaData(&files);
  std::string deletion_sst;
  for (const LiveFileMetaData& file : files) {
    if (file.largest_seqno == source->GetLatestSequenceNumber()) {
      deletion_sst = file.directory + "/" + file.relative_filename;
    }
  }
  ASSERT_FALSE(deletion_sst.empty());
  edit.add_files = {{deletion_sst, 5}};
  ASSERT_EQ(Status::kNotSupported,
            db_->ApplyLsmEdit(LsmEditOptions{}, {edit}).code());
  ASSERT_EQ(0, NumTableFilesAtLevel(5));
  ASSERT_OK(source->Close());
}

TEST_F(LsmEditTest, RejectsUnflushedMemtable) {
  ASSERT_OK(Put("unflushed", "live"));
  ASSERT_EQ(Status::kTryAgain, AddAtLevel("incoming", 2, "new").code());
  ASSERT_EQ("live", Get("unflushed"));
  ASSERT_EQ("NOT_FOUND", Get("m1"));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
