//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
#include "rocksdb/utilities/ldb_cmd.h"

#include <array>
#include <cassert>
#include <cinttypes>
#include <cstdio>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <sstream>
#include <utility>

#include "db/blog/blog_reader.h"
#include "db/blog/blog_writer.h"
#include "db/db_test_util.h"
#include "db/log_format.h"
#include "db/version_set.h"
#include "db/wal_reader.h"
#include "db/write_batch_internal.h"
#include "db/write_controller.h"
#include "env/composite_env_wrapper.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "file/sequence_file_reader.h"
#include "gtest/gtest.h"
#include "options/db_options.h"
#include "port/stack_trace.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/advanced_options.h"
#include "rocksdb/cache.h"
#include "rocksdb/comparator.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/file_checksum.h"
#include "rocksdb/file_system.h"
#include "rocksdb/metadata.h"
#include "rocksdb/sst_partitioner.h"
#include "rocksdb/table.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/debug.h"
#include "rocksdb/utilities/options_util.h"
#include "rocksdb/wal_iterator.h"
#include "rocksdb/write_buffer_manager.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/file_checksum_helper.h"
#include "util/random.h"
#include "utilities/blob_db/blob_dump_tool.h"

using std::map;
using std::string;
using std::vector;

namespace ROCKSDB_NAMESPACE {

namespace {

Status GetBlobFiles(Env* env, const std::string& dbname,
                    std::vector<std::string>* blob_files) {
  assert(env != nullptr);
  assert(blob_files != nullptr);

  blob_files->clear();
  std::vector<std::string> files;
  Status s = env->GetChildren(dbname, &files);
  if (!s.ok()) {
    return s;
  }

  for (const auto& file : files) {
    if (file.size() > 5 && file.substr(file.size() - 5) == ".blob") {
      blob_files->push_back(file);
    }
  }
  return Status::OK();
}

struct DumpWalResult {
  int rc = 0;
  std::string out;
  std::string err;
};

DumpWalResult RunDumpWal(const Options& options, const std::string& wal_path,
                         bool print_value) {
  const std::string wal_arg = "--walfile=" + wal_path;
  const char* argv[] = {"./ldb", "dump_wal", wal_arg.c_str(), "--print_value"};
  DumpWalResult result;
  ::testing::internal::CaptureStdout();
  ::testing::internal::CaptureStderr();
  result.rc = LDBCommandRunner::RunCommand(print_value ? 4 : 3, argv, options,
                                           LDBOptions(), nullptr);
  result.err = ::testing::internal::GetCapturedStderr();
  result.out = ::testing::internal::GetCapturedStdout();
  return result;
}

DumpWalResult RunDumpWal(const Options& options, const std::string& wal_path) {
  return RunDumpWal(options, wal_path, /*print_value=*/false);
}

bool DumpHasKey(const DumpWalResult& result, const std::string& key) {
  return result.out.find(Slice(key).ToString(/*hex=*/true)) !=
         std::string::npos;
}

}  // namespace

class LdbCmdTest : public testing::Test {
 public:
  LdbCmdTest() : testing::Test() {}

  Env* TryLoadCustomOrDefaultEnv() {
    Env* env = Env::Default();
    EXPECT_OK(test::CreateEnvFromSystem(ConfigOptions(), &env, &env_guard_));
    return env;
  }

 private:
  std::shared_ptr<Env> env_guard_;
};

TEST_F(LdbCmdTest, HelpAndVersion) {
  Options o;
  o.env = TryLoadCustomOrDefaultEnv();
  LDBOptions lo;
  static const char* help[] = {"./ldb", "--help"};
  ASSERT_EQ(0, LDBCommandRunner::RunCommand(2, help, o, lo, nullptr));
  static const char* version[] = {"./ldb", "--version"};
  ASSERT_EQ(0, LDBCommandRunner::RunCommand(2, version, o, lo, nullptr));
  static const char* bad[] = {"./ldb", "--not_an_option"};
  ASSERT_NE(0, LDBCommandRunner::RunCommand(2, bad, o, lo, nullptr));
}

TEST_F(LdbCmdTest, DumpPastCorruptedWalRecord) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.wal_compression = kNoCompression;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_corrupted_wal_test");
  for (bool blog : {false, true}) {
    SCOPED_TRACE(blog ? "blog WAL" : "legacy WAL");
    options.use_blog_format_for_wals = blog;
    ASSERT_OK(DestroyDB(dbname, options));
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(options, dbname, &db));
    ASSERT_OK(db->Put(WriteOptions(), "key1", std::string(1000, 'a')));
    ASSERT_OK(db->Put(WriteOptions(), "key2", std::string(1000, 'b')));
    // Put the final record beyond the legacy reader's damaged block.
    ASSERT_OK(db->Put(WriteOptions(), "filler", std::string(40000, 'f')));
    ASSERT_OK(db->Put(WriteOptions(), "key3", std::string(1000, 'c')));
    VectorLogPtr wal_files;
    ASSERT_OK(db->GetSortedWalFiles(wal_files));
    ASSERT_EQ(wal_files.size(), 1U);
    const std::string wal_path = LogFileName(dbname, wal_files[0]->LogNumber());
    ASSERT_OK(db->Close());
    db.reset();

    std::string contents;
    ASSERT_OK(ReadFileToString(options.env, wal_path, &contents));
    const size_t pos = contents.find(std::string(1000, 'b'));
    ASSERT_NE(pos, std::string::npos);
    contents[pos + 500] = 'Z';
    ASSERT_OK(WriteStringToFile(options.env, contents, wal_path,
                                /*should_sync=*/true));
    const DumpWalResult result = RunDumpWal(options, wal_path);
    EXPECT_EQ(result.rc, 0);
    EXPECT_TRUE(DumpHasKey(result, "key1"));
    EXPECT_FALSE(DumpHasKey(result, "key2"));
    EXPECT_TRUE(DumpHasKey(result, "key3"));
    ASSERT_OK(DestroyDB(dbname, options));
  }
}

// dump_wal prints the BlobIndex of a value separated into a blog WAL
// (blob_direct_write_v2) and, with --print_value, the value, for a plain Put
// and for a blob column of an entity.
TEST_F(LdbCmdTest, DumpWalPrintsSeparatedValues) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.use_blog_format_for_wals = true;
  options.blob_direct_write_v2 = true;
  options.enable_blob_files = true;
  options.min_blob_size = 64;
  options.avoid_flush_during_recovery = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blog_separated_value_test");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  const std::string value(200, 'v');
  const std::string column_value(300, 'c');
  ASSERT_OK(db->Put(WriteOptions(), "separated", value));
  ASSERT_OK(db->PutEntity(WriteOptions(), db->DefaultColumnFamily(), "entity",
                          {{"big", column_value}, {"small", "s"}}));
  std::unique_ptr<WalFile> wal;
  ASSERT_OK(db->GetCurrentWalFile(&wal));
  const std::string blog_path = dbname + wal->PathName();
  ASSERT_OK(db->Close());
  db.reset();

  DumpWalResult result = RunDumpWal(options, blog_path);
  EXPECT_EQ(result.rc, 0) << result.err;
  EXPECT_NE(result.out.find("PUT_BLOB_INDEX(0) : "), std::string::npos)
      << result.out;
  EXPECT_NE(result.out.find("[blob ref]"), std::string::npos) << result.out;
  EXPECT_EQ(result.out.find(Slice(value).ToString(/*hex=*/true)),
            std::string::npos);

  const std::string wal_arg = "--walfile=" + blog_path;
  const char* argv[] = {"./ldb", "dump_wal", wal_arg.c_str(), "--print_value"};
  ::testing::internal::CaptureStdout();
  ::testing::internal::CaptureStderr();
  const int rc =
      LDBCommandRunner::RunCommand(4, argv, options, LDBOptions(), nullptr);
  const std::string err = ::testing::internal::GetCapturedStderr();
  const std::string out = ::testing::internal::GetCapturedStdout();
  EXPECT_EQ(rc, 0) << err;
  EXPECT_NE(out.find("PUT_BLOB_INDEX(0) : "), std::string::npos) << out;
  EXPECT_NE(out.find(Slice(value).ToString(/*hex=*/true)), std::string::npos)
      << out;
  EXPECT_NE(out.find(Slice(column_value).ToString(/*hex=*/true)),
            std::string::npos)
      << out;
  ASSERT_OK(DestroyDB(dbname, options));
}

// dump_wal --print_value prints no value from a WAL that declares a blob
// compression manager other than the built-in one, even an uncompressed
// one, and fails.
TEST_F(LdbCmdTest, DumpWalRefusesCustomDeclarationOfUncompressedBlobs) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.use_blog_format_for_wals = true;
  options.blob_direct_write_v2 = true;
  options.enable_blob_files = true;
  options.min_blob_size = 64;
  options.blob_compression_type = kNoCompression;
  options.avoid_flush_during_recovery = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blog_custom_declaration_test");
  ASSERT_OK(DestroyDB(dbname, options));
  SyncPoint::GetInstance()->SetCallBack(
      "DBImpl::CreateWAL:BlobCompressionCompatibilityName",
      [](void* arg) { *static_cast<std::string*>(arg) = "BdwV2TestManager"; });
  SyncPoint::GetInstance()->EnableProcessing();
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  const std::string value(200, 'v');
  ASSERT_OK(db->Put(WriteOptions(), "separated", value));
  std::unique_ptr<WalFile> wal;
  ASSERT_OK(db->GetCurrentWalFile(&wal));
  const std::string blog_path = dbname + wal->PathName();
  ASSERT_OK(db->Close());
  db.reset();

  const DumpWalResult result =
      RunDumpWal(options, blog_path, /*print_value=*/true);
  EXPECT_NE(result.rc, 0);
  EXPECT_NE(result.out.find("BdwV2TestManager"), std::string::npos)
      << result.out;
  EXPECT_EQ(result.out.find(Slice(value).ToString(/*hex=*/true)),
            std::string::npos)
      << result.out;
  ASSERT_OK(DestroyDB(dbname, options));
}

// dump_wal creates the decoder getter of a WAL's blob records at the first
// value it prints: a blog WAL whose batches reference none of them creates
// none.
TEST_F(LdbCmdTest, DumpWalCreatesBlobDecoderGetterAtFirstReference) {
  for (bool separate : {false, true}) {
    SCOPED_TRACE("separate=" + std::to_string(separate));
    Options options;
    options.env = TryLoadCustomOrDefaultEnv();
    options.create_if_missing = true;
    options.use_blog_format_for_wals = true;
    options.blob_direct_write_v2 = true;
    options.enable_blob_files = true;
    options.min_blob_size = 64;
    options.avoid_flush_during_recovery = true;
    const std::string dbname =
        test::PerThreadDBPath(options.env, "ldb_blog_decoder_test");
    ASSERT_OK(DestroyDB(dbname, options));
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(options, dbname, &db));
    ASSERT_OK(
        db->Put(WriteOptions(), "key", std::string(separate ? 200 : 10, 'v')));
    std::unique_ptr<WalFile> wal;
    ASSERT_OK(db->GetCurrentWalFile(&wal));
    const std::string blog_path = dbname + wal->PathName();
    ASSERT_OK(db->Close());
    db.reset();

    int getters = 0;
    SyncPoint::GetInstance()->SetCallBack("NewWalBlobDecompressorGetter",
                                          [&](void*) { ++getters; });
    SyncPoint::GetInstance()->EnableProcessing();
    const DumpWalResult result =
        RunDumpWal(options, blog_path, /*print_value=*/true);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_EQ(result.rc, 0) << result.out;
    EXPECT_EQ(getters, separate ? 1 : 0);
    ASSERT_OK(DestroyDB(dbname, options));
  }
}

// An entity that does not decode (accepted by a write, as without
// blob_direct_write_v2) is printed as written by dump_wal --print_value, and
// the dump goes on.
TEST_F(LdbCmdTest, DumpWalPrintsUndecodableEntityRaw) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.use_blog_format_for_wals = true;
  options.blob_direct_write_v2 = true;
  options.enable_blob_files = true;
  options.min_blob_size = 64;
  options.avoid_flush_during_shutdown = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blog_undecodable_entity_test");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  WriteBatch batch;
  std::string garbage(100, 'g');
  garbage[0] = '\x7f';  // unsupported wide column version
  ASSERT_OK(WriteBatchInternal::PutEntitySerialized(&batch, 0, "bad", garbage));
  ASSERT_OK(db->Write(WriteOptions(), &batch));
  ASSERT_OK(db->Put(WriteOptions(), "after", "a"));
  std::unique_ptr<WalFile> wal;
  ASSERT_OK(db->GetCurrentWalFile(&wal));
  const std::string blog_path = dbname + wal->PathName();
  ASSERT_OK(db->Close());
  db.reset();

  const DumpWalResult result =
      RunDumpWal(options, blog_path, /*print_value=*/true);
  EXPECT_EQ(result.rc, 0) << result.err;
  EXPECT_NE(result.out.find(Slice(garbage).ToString(/*hex=*/true)),
            std::string::npos)
      << result.out;
  EXPECT_TRUE(DumpHasKey(result, "after")) << result.out;
  ASSERT_OK(DestroyDB(dbname, options));
}

// dump_wal reports an entry whose blob record is lost in its row and goes on
// with the rest of the WAL, then exits failed; values are printed only with
// --print_value.
TEST_F(LdbCmdTest, DumpBlogWalContinuesAfterDamagedBlob) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.use_blog_format_for_wals = true;
  options.blob_direct_write_v2 = true;
  options.enable_blob_files = true;
  options.min_blob_size = 64;
  options.avoid_flush_during_recovery = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blog_damaged_blob_test");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  const std::string damaged(200, 'd');
  const std::string healthy(300, 'h');
  ASSERT_OK(db->Put(WriteOptions(), "damaged", damaged));
  ASSERT_OK(db->Put(WriteOptions(), "after", healthy));
  std::unique_ptr<WalFile> wal;
  ASSERT_OK(db->GetCurrentWalFile(&wal));
  const std::string blog_path = dbname + wal->PathName();
  ASSERT_OK(db->Close());
  db.reset();
  std::string contents;
  ASSERT_OK(ReadFileToString(options.env, blog_path, &contents));
  const size_t pos = contents.find(damaged);
  ASSERT_NE(pos, std::string::npos);
  contents[pos + 10] ^= 0x55;
  ASSERT_OK(WriteStringToFile(options.env, contents, blog_path,
                              /*should_sync=*/true));

  for (bool print_value : {false, true}) {
    SCOPED_TRACE("print_value=" + std::to_string(print_value));
    // Payloads are retained only to print values.
    WalBlobRetention retention = WalBlobRetention::kNone;
    SyncPoint::GetInstance()->SetCallBack(
        "BlogWalReader::SetRetainPreambleBlobs",
        [&](void* arg) { retention = *static_cast<WalBlobRetention*>(arg); });
    SyncPoint::GetInstance()->EnableProcessing();
    const DumpWalResult result = RunDumpWal(options, blog_path, print_value);
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    EXPECT_EQ(retention, print_value ? WalBlobRetention::kPayloads
                                     : WalBlobRetention::kOffsets);
    EXPECT_NE(result.rc, 0);
    EXPECT_NE(result.out.find("error: "), std::string::npos) << result.out;
    EXPECT_TRUE(DumpHasKey(result, "damaged"));
    EXPECT_TRUE(DumpHasKey(result, "after"));
    EXPECT_EQ(result.out.find(Slice(healthy).ToString(/*hex=*/true)) !=
                  std::string::npos,
              print_value)
        << result.out;
  }
  ASSERT_OK(DestroyDB(dbname, options));
}

TEST_F(LdbCmdTest, DumpRecycledLegacyWalReportsNoCorruption) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.recycle_log_file_num = 1;
  options.wal_compression = kNoCompression;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_recycled_wal_test");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  // Retire WALs holding large records so the current WAL reuses one of them.
  // The stale tail must extend past the first block, or the legacy reader
  // reaches EOF and stops quietly in every mode.
  constexpr size_t kLargeValueSize = 3 * log::kBlockSize;
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), "large" + std::to_string(i),
                      std::string(kLargeValueSize, 'x')));
    ASSERT_OK(db->Flush(FlushOptions()));
    ASSERT_OK(static_cast_with_check<DBImpl>(db->GetRootDB())
                  ->TEST_WaitForBackgroundWork());
  }
  ASSERT_OK(db->Put(WriteOptions(), "small", "value"));
  std::unique_ptr<LogFile> wal;
  ASSERT_OK(db->GetCurrentWalFile(&wal));
  const uint64_t wal_number = wal->LogNumber();
  // Copy before Close, which trims the previous incarnation's stale tail.
  std::string contents;
  ASSERT_OK(ReadFileToString(options.env, LogFileName(dbname, wal_number),
                             &contents));
  ASSERT_OK(db->Close());
  db.reset();
  ASSERT_GT(contents.size(), kLargeValueSize);

  const std::string copy_dir = dbname + "_copy";
  ASSERT_OK(options.env->CreateDirIfMissing(copy_dir));
  const std::string copy_path = LogFileName(copy_dir, wal_number);
  ASSERT_OK(WriteStringToFile(options.env, contents, copy_path));
  const DumpWalResult result = RunDumpWal(options, copy_path);
  EXPECT_EQ(result.rc, 0);
  EXPECT_TRUE(DumpHasKey(result, "small"));
  EXPECT_EQ(result.err.find("Corruption"), std::string::npos) << result.err;

  ASSERT_OK(options.env->DeleteFile(copy_path));
  ASSERT_OK(options.env->DeleteDir(copy_dir));
  ASSERT_OK(DestroyDB(dbname, options));
}

TEST_F(LdbCmdTest, DumpWalWithUnparsableFileName) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_unparsable_wal_name_test");
  // dump_wal accepts any *.log name, but only NNNNNN.log yields a log number.
  const std::string copy_path =
      test::PerThreadDBPath(options.env, "ldb_wal_copy") + ".log";
  for (bool blog : {false, true}) {
    SCOPED_TRACE(blog ? "blog WAL" : "legacy WAL");
    options.use_blog_format_for_wals = blog;
    ASSERT_OK(DestroyDB(dbname, options));
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(options, dbname, &db));
    ASSERT_OK(db->Put(WriteOptions(), "key1", "value1"));
    std::unique_ptr<LogFile> wal;
    ASSERT_OK(db->GetCurrentWalFile(&wal));
    std::string contents;
    ASSERT_OK(ReadFileToString(
        options.env, LogFileName(dbname, wal->LogNumber()), &contents));
    ASSERT_OK(db->Close());
    db.reset();
    ASSERT_OK(WriteStringToFile(options.env, contents, copy_path));

    const DumpWalResult result = RunDumpWal(options, copy_path);
    if (blog) {
      EXPECT_NE(result.rc, 0);
      EXPECT_NE(result.err.find("Cannot determine the log number"),
                std::string::npos)
          << result.err;
    } else {
      EXPECT_EQ(result.rc, 0);
      EXPECT_TRUE(DumpHasKey(result, "key1"));
    }
    ASSERT_OK(options.env->DeleteFile(copy_path));
    ASSERT_OK(DestroyDB(dbname, options));
  }
}

TEST_F(LdbCmdTest, HexToString) {
  // map input to expected outputs.
  // odd number of "hex" half bytes doesn't make sense
  map<string, vector<int>> inputMap = {
      {"0x07", {7}},        {"0x5050", {80, 80}},          {"0xFF", {-1}},
      {"0x1234", {18, 52}}, {"0xaaAbAC", {-86, -85, -84}}, {"0x1203", {18, 3}},
  };

  for (const auto& inPair : inputMap) {
    auto actual = ROCKSDB_NAMESPACE::LDBCommand::HexToString(inPair.first);
    auto expected = inPair.second;
    for (unsigned int i = 0; i < actual.length(); i++) {
      EXPECT_EQ(expected[i], static_cast<int>((signed char)actual[i]));
    }
    auto reverse = ROCKSDB_NAMESPACE::LDBCommand::StringToHex(actual);
    EXPECT_STRCASEEQ(inPair.first.c_str(), reverse.c_str());
  }
}

TEST_F(LdbCmdTest, RebindOptionsFileWithWals) {
  Options opts;
  opts.env = TryLoadCustomOrDefaultEnv();
  opts.create_if_missing = true;
  opts.track_options_file_number_in_manifest = true;
  opts.WAL_ttl_seconds = 86400;
  const std::string dbname = test::PerThreadDBPath(opts.env, "ldb_rebind_test");
  for (bool blog : {false, true}) {
    for (bool archive : {false, true}) {
      SCOPED_TRACE(blog ? "blog WAL" : "legacy WAL");
      SCOPED_TRACE(archive ? "archived WAL" : "live WAL");
      opts.use_blog_format_for_wals = blog;
      ASSERT_OK(DestroyDB(dbname, opts));
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(opts, dbname, &db));
      WriteBatch batch;
      ASSERT_OK(batch.Put("key1", "value1"));
      ASSERT_OK(batch.Put("key2", "value2"));
      ASSERT_OK(batch.Put("key3", "value3"));
      ASSERT_OK(db->Write(WriteOptions(), &batch));
      // Keep corruption before an intact record, including unsealed WALs.
      ASSERT_OK(db->Put(WriteOptions(), "tail", "tail-value"));
      VectorLogPtr wals;
      ASSERT_OK(db->GetSortedWalFiles(wals));
      ASSERT_EQ(1U, wals.size());
      const uint64_t wal_number = wals.front()->LogNumber();
      if (archive) {
        FlushOptions flush_options;
        flush_options.wait = true;
        ASSERT_OK(db->Flush(flush_options));
      }
      ASSERT_OK(db->Close());
      db.reset();
      const std::string wal_path = archive
                                       ? ArchivedLogFileName(dbname, wal_number)
                                       : LogFileName(dbname, wal_number);
      ASSERT_OK(opts.env->FileExists(wal_path));
      ASSERT_OK(WriteStringToFile(opts.env, "",
                                  LogFileName(dbname, wal_number + 1000)));
      std::string selected_options;
      ASSERT_OK(GetLatestOptionsFileName(dbname, opts.env, &selected_options));
      const std::string db_arg = "--db=" + dbname;
      const std::string options_arg = "--options_file=" + selected_options;
      const char* argv[] = {"./ldb", "update_manifest", db_arg.c_str(),
                            "--rebind_options_file", options_arg.c_str()};

      // Leave room for only two WAL entries; this WAL contains four.
      constexpr uint64_t kWritableOpenHeadroom =
          3 * uint64_t{std::numeric_limits<uint32_t>::max()} + 16;
      const std::string boundary_file =
          OptionsFileName(dbname, kFileNumberMask - kWritableOpenHeadroom - 6);
      ASSERT_OK(WriteStringToFile(opts.env, "", boundary_file));
      ::testing::internal::CaptureStderr();
      const int boundary_rc =
          LDBCommandRunner::RunCommand(5, argv, opts, LDBOptions(), nullptr);
      const std::string error = ::testing::internal::GetCapturedStderr();
      ASSERT_NE(0, boundary_rc);
      ASSERT_NE(std::string::npos, error.find("File number space exhausted"))
          << error;
      ASSERT_OK(opts.env->DeleteFile(boundary_file));

      ASSERT_EQ(0, LDBCommandRunner::RunCommand(5, argv, opts, LDBOptions(),
                                                nullptr));
      std::string wal_contents;
      ASSERT_OK(ReadFileToString(opts.env, wal_path, &wal_contents));
      std::string corrupted_wal = wal_contents;
      const size_t value_offset = corrupted_wal.find("value3");
      ASSERT_NE(std::string::npos, value_offset);
      corrupted_wal[value_offset] ^= 1;
      ASSERT_OK(WriteStringToFile(opts.env, corrupted_wal, wal_path));
      ::testing::internal::CaptureStderr();
      const int corrupt_rc =
          LDBCommandRunner::RunCommand(5, argv, opts, LDBOptions(), nullptr);
      const std::string corrupt_error =
          ::testing::internal::GetCapturedStderr();
      ASSERT_NE(0, corrupt_rc);
      ASSERT_NE(std::string::npos, corrupt_error.find("Corruption"))
          << corrupt_error;
      ASSERT_OK(WriteStringToFile(opts.env, wal_contents, wal_path));
      ASSERT_OK(DB::Open(opts, dbname, &db));
      std::string value;
      ASSERT_OK(db->Get(ReadOptions(), "key3", &value));
      ASSERT_EQ("value3", value);
      ASSERT_OK(db->Close());
    }
  }
  ASSERT_OK(DestroyDB(dbname, opts));
}

TEST_F(LdbCmdTest, HexToStringBadInputs) {
  const vector<string> badInputs = {
      "0xZZ", "123", "0xx5", "0x111G", "0x123", "Ox12", "0xT", "0x1Q1",
  };
  for (const auto& badInput : badInputs) {
    try {
      ROCKSDB_NAMESPACE::LDBCommand::HexToString(badInput);
      std::cerr << "Should fail on bad hex value: " << badInput << "\n";
      FAIL();
    } catch (...) {
    }
  }
}

TEST_F(LdbCmdTest, MemEnv) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  for (int i = 0; i < 100; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    ASSERT_OK(db->Put(wopts, buf, buf));
  }
  FlushOptions fopts;
  fopts.wait = true;
  ASSERT_OK(db->Flush(fopts));

  db.reset();

  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
  char arg3[] = "dump_live_files";
  char* argv[] = {arg1, arg2, arg3};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(3, argv, opts, LDBOptions(), nullptr));
}

class FileChecksumTestHelper {
 private:
  Options options_;
  DB* db_;
  std::string dbname_;

  Status VerifyChecksum(LiveFileMetaData& file_meta) {
    std::string cur_checksum;
    std::string checksum_func_name;

    Status s;
    EnvOptions soptions;
    std::unique_ptr<SequentialFile> file_reader;
    std::string file_path = dbname_ + "/" + file_meta.name;
    s = options_.env->NewSequentialFile(file_path, &file_reader, soptions);
    if (!s.ok()) {
      return s;
    }
    std::unique_ptr<char[]> scratch(new char[2048]);
    Slice result;
    FileChecksumGenFactory* file_checksum_gen_factory =
        options_.file_checksum_gen_factory.get();
    if (file_checksum_gen_factory == nullptr) {
      cur_checksum = kUnknownFileChecksum;
      checksum_func_name = kUnknownFileChecksumFuncName;
    } else {
      FileChecksumGenContext gen_context;
      gen_context.file_name = file_meta.name;
      std::unique_ptr<FileChecksumGenerator> file_checksum_gen =
          file_checksum_gen_factory->CreateFileChecksumGenerator(gen_context);
      checksum_func_name = file_checksum_gen->Name();
      s = file_reader->Read(2048, &result, scratch.get());
      if (!s.ok()) {
        return s;
      }
      while (result.size() != 0) {
        file_checksum_gen->Update(scratch.get(), result.size());
        s = file_reader->Read(2048, &result, scratch.get());
        if (!s.ok()) {
          return s;
        }
      }
      file_checksum_gen->Finalize();
      cur_checksum = file_checksum_gen->GetChecksum();
    }

    std::string stored_checksum = file_meta.file_checksum;
    std::string stored_checksum_func_name = file_meta.file_checksum_func_name;
    if ((cur_checksum != stored_checksum) ||
        (checksum_func_name != stored_checksum_func_name)) {
      return Status::Corruption(
          "Checksum does not match! The file: " + file_meta.name +
          ", checksum name: " + stored_checksum_func_name + " and checksum " +
          stored_checksum + ". However, expected checksum name: " +
          checksum_func_name + " and checksum " + cur_checksum);
    }
    return Status::OK();
  }

 public:
  FileChecksumTestHelper(Options& options, DB* db, std::string db_name)
      : options_(options), db_(db), dbname_(std::move(db_name)) {}
  ~FileChecksumTestHelper() = default;

  // Verify the checksum information in Manifest.
  Status VerifyChecksumInManifest(
      const std::vector<LiveFileMetaData>& live_files) {
    // Step 1: verify if the dbname_ is correct
    if (dbname_.back() != '/') {
      dbname_.append("/");
    }

    // Step 2, get the the checksum information by recovering the VersionSet
    // from Manifest.
    std::unique_ptr<FileChecksumList> checksum_list(NewFileChecksumList());
    EnvOptions sopt;
    std::shared_ptr<Cache> tc(NewLRUCache(options_.max_open_files - 10,
                                          options_.table_cache_numshardbits));
    options_.db_paths.emplace_back(dbname_, 0);
    options_.num_levels = 64;
    WriteController wc(options_.delayed_write_rate);
    WriteBufferManager wb(options_.db_write_buffer_size);
    ImmutableDBOptions immutable_db_options(options_);
    VersionSet versions(dbname_, &immutable_db_options,
                        MutableDBOptions{options_}, sopt, tc.get(), &wb, &wc,
                        nullptr, nullptr, "", "",
                        options_.daily_offpeak_time_utc, nullptr,
                        /*read_only=*/false);
    std::vector<std::string> cf_name_list;
    Status s;
    s = versions.ListColumnFamilies(&cf_name_list, dbname_,
                                    immutable_db_options.fs.get());
    if (s.ok()) {
      std::vector<ColumnFamilyDescriptor> cf_list;
      for (const auto& name : cf_name_list) {
        fprintf(stdout, "cf_name: %s", name.c_str());
        cf_list.emplace_back(name, ColumnFamilyOptions(options_));
      }
      s = versions.Recover(cf_list, true);
    }
    if (s.ok()) {
      s = versions.GetLiveFilesChecksumInfo(checksum_list.get());
    }
    if (!s.ok()) {
      return s;
    }

    // Step 3 verify the checksum
    if (live_files.size() != checksum_list->size()) {
      return Status::Corruption("The number of files does not match!");
    }
    for (size_t i = 0; i < live_files.size(); i++) {
      std::string stored_checksum;
      std::string stored_func_name;
      s = checksum_list->SearchOneFileChecksum(
          live_files[i].file_number, &stored_checksum, &stored_func_name);
      if (s.IsNotFound()) {
        return s;
      }
      if (live_files[i].file_checksum != stored_checksum ||
          live_files[i].file_checksum_func_name != stored_func_name) {
        return Status::Corruption(
            std::string("Checksum does not match! The file: ")
                .append(std::to_string(live_files[i].file_number))
                .append(". In Manifest, checksum name: ")
                .append(stored_func_name)
                .append(" and checksum ")
                .append(stored_checksum)
                .append(". However, expected checksum name: ")
                .append(live_files[i].file_checksum_func_name)
                .append(" and checksum ")
                .append(live_files[i].file_checksum));
      }
    }
    return Status::OK();
  }

  // Verify the checksum of each file by recalculting the checksum and
  // comparing it with the one being generated when a SST file is created.
  Status VerifyEachFileChecksum() {
    assert(db_ != nullptr);
    EXPECT_OK(db_->DisableFileDeletions());
    std::vector<LiveFileMetaData> live_files;
    db_->GetLiveFilesMetaData(&live_files);
    Status cs;
    for (auto a_file : live_files) {
      cs = VerifyChecksum(a_file);
      if (!cs.ok()) {
        break;
      }
    }
    EXPECT_OK(db_->EnableFileDeletions());
    return cs;
  }
};

TEST_F(LdbCmdTest, DumpFileChecksumNoChecksum) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  FlushOptions fopts;
  fopts.wait = true;
  Random rnd(test::RandomSeed());
  for (int i = 0; i < 200; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 100; i < 300; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 200; i < 400; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 300; i < 400; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  ASSERT_OK(db->Close());
  db.reset();

  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
  char arg3[] = "file_checksum_dump";
  char arg4[] = "--hex";
  char* argv[] = {arg1, arg2, arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify each sst file checksum value and checksum name
  FileChecksumTestHelper fct_helper(opts, db.get(), dbname);
  ASSERT_OK(fct_helper.VerifyEachFileChecksum());

  // Manually trigger compaction
  char b_buf[16];
  snprintf(b_buf, sizeof(b_buf), "%08d", 0);
  char e_buf[16];
  snprintf(e_buf, sizeof(e_buf), "%08d", 399);
  Slice begin(b_buf);
  Slice end(e_buf);
  CompactRangeOptions options;
  ASSERT_OK(db->CompactRange(options, &begin, &end));
  // Verify each sst file checksum after compaction
  FileChecksumTestHelper fct_helper_ac(opts, db.get(), dbname);
  ASSERT_OK(fct_helper_ac.VerifyEachFileChecksum());

  ASSERT_OK(db->Close());
  db.reset();

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify the checksum information in memory is the same as that in Manifest;
  std::vector<LiveFileMetaData> live_files;
  db->GetLiveFilesMetaData(&live_files);
  db.reset();
  ASSERT_OK(fct_helper_ac.VerifyChecksumInManifest(live_files));
}

TEST_F(LdbCmdTest, BlobDBDumpFileChecksumNoChecksum) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;
  opts.enable_blob_files = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  FlushOptions fopts;
  fopts.wait = true;
  Random rnd(test::RandomSeed());
  for (int i = 0; i < 200; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 100; i < 300; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 200; i < 400; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 300; i < 400; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  ASSERT_OK(db->Close());
  db.reset();

  char arg1[] = "./ldb";
  std::string arg2_str = "--db=" + dbname;
  char arg3[] = "file_checksum_dump";
  char arg4[] = "--hex";
  char* argv[] = {arg1, const_cast<char*>(arg2_str.c_str()), arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify each sst and blob file checksum value and checksum name
  FileChecksumTestHelper fct_helper(opts, db.get(), dbname);
  ASSERT_OK(fct_helper.VerifyEachFileChecksum());

  // Manually trigger compaction
  std::ostringstream oss_b_buf;
  oss_b_buf << std::setfill('0') << std::setw(8) << std::fixed << 0;
  std::ostringstream oss_e_buf;
  oss_e_buf << std::setfill('0') << std::setw(8) << std::fixed << 399;
  std::string b_buf = oss_b_buf.str();
  std::string e_buf = oss_e_buf.str();
  Slice begin(b_buf);
  Slice end(e_buf);

  CompactRangeOptions options;
  ASSERT_OK(db->CompactRange(options, &begin, &end));
  // Verify each sst file checksum after compaction
  FileChecksumTestHelper fct_helper_ac(opts, db.get(), dbname);
  ASSERT_OK(fct_helper_ac.VerifyEachFileChecksum());

  ASSERT_OK(db->Close());
  db.reset();

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));
}

TEST_F(LdbCmdTest, DumpFileChecksumCRC32) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;
  opts.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  FlushOptions fopts;
  fopts.wait = true;
  Random rnd(test::RandomSeed());
  for (int i = 0; i < 100; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 50; i < 150; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 100; i < 200; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 150; i < 250; i++) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08d", i);
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, buf, v));
  }
  ASSERT_OK(db->Flush(fopts));
  ASSERT_OK(db->Close());
  db.reset();

  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
  char arg3[] = "file_checksum_dump";
  char arg4[] = "--hex";
  char* argv[] = {arg1, arg2, arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify each sst file checksum value and checksum name
  FileChecksumTestHelper fct_helper(opts, db.get(), dbname);
  ASSERT_OK(fct_helper.VerifyEachFileChecksum());

  // Manually trigger compaction
  char b_buf[16];
  snprintf(b_buf, sizeof(b_buf), "%08d", 0);
  char e_buf[16];
  snprintf(e_buf, sizeof(e_buf), "%08d", 249);
  Slice begin(b_buf);
  Slice end(e_buf);
  CompactRangeOptions options;
  ASSERT_OK(db->CompactRange(options, &begin, &end));
  // Verify each sst file checksum after compaction
  FileChecksumTestHelper fct_helper_ac(opts, db.get(), dbname);
  ASSERT_OK(fct_helper_ac.VerifyEachFileChecksum());

  ASSERT_OK(db->Close());
  db.reset();

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify the checksum information in memory is the same as that in Manifest;
  std::vector<LiveFileMetaData> live_files;
  db->GetLiveFilesMetaData(&live_files);
  ASSERT_OK(fct_helper_ac.VerifyChecksumInManifest(live_files));

  ASSERT_OK(db->Close());
  db.reset();
}

TEST_F(LdbCmdTest, BlobDBDumpFileChecksumCRC32) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;
  opts.file_checksum_gen_factory = GetFileChecksumGenCrc32cFactory();
  opts.enable_blob_files = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  FlushOptions fopts;
  fopts.wait = true;
  Random rnd(test::RandomSeed());
  for (int i = 0; i < 100; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 50; i < 150; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 100; i < 200; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  for (int i = 150; i < 250; i++) {
    std::ostringstream oss;
    oss << std::setfill('0') << std::setw(8) << std::fixed << i;
    std::string v = rnd.RandomString(100);
    ASSERT_OK(db->Put(wopts, oss.str(), v));
  }
  ASSERT_OK(db->Flush(fopts));
  ASSERT_OK(db->Close());
  db.reset();

  char arg1[] = "./ldb";
  std::string arg2_str = "--db=" + dbname;
  char arg3[] = "file_checksum_dump";
  char arg4[] = "--hex";
  char* argv[] = {arg1, const_cast<char*>(arg2_str.c_str()), arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Verify each sst and blob file checksum value and checksum name
  FileChecksumTestHelper fct_helper(opts, db.get(), dbname);
  ASSERT_OK(fct_helper.VerifyEachFileChecksum());

  // Manually trigger compaction
  std::ostringstream oss_b_buf;
  oss_b_buf << std::setfill('0') << std::setw(8) << std::fixed << 0;
  std::ostringstream oss_e_buf;
  oss_e_buf << std::setfill('0') << std::setw(8) << std::fixed << 249;
  std::string b_buf = oss_b_buf.str();
  std::string e_buf = oss_e_buf.str();
  Slice begin(b_buf);
  Slice end(e_buf);

  CompactRangeOptions options;
  ASSERT_OK(db->CompactRange(options, &begin, &end));
  // Verify each sst file checksum after compaction
  FileChecksumTestHelper fct_helper_ac(opts, db.get(), dbname);
  ASSERT_OK(fct_helper_ac.VerifyEachFileChecksum());

  ASSERT_OK(db->Close());
  db.reset();

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));
}

TEST_F(LdbCmdTest, DumpBlogBlobFile) {
  Options opts;
  opts.env = Env::Default();
  opts.create_if_missing = true;
  opts.enable_blob_files = true;
  opts.min_blob_size = 0;
  opts.use_blog_format_for_blobs = true;
  opts.disable_auto_compactions = true;

  const std::string dbname = test::PerThreadDBPath(opts.env, "ldb_cmd_test");
  ASSERT_OK(DestroyDB(dbname, opts));

  TEST_BlogNoncanonicalConfig noncanonical_config;
  noncanonical_config.enabled = true;
  noncanonical_config.seed = 17;
  noncanonical_config.inject_auxiliary_record_one_in = 1;
  noncanonical_config.max_auxiliary_payload_bytes = 8;
  TEST_BlogNoncanonicalConfigScope config_scope(noncanonical_config);

  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(opts, dbname, &db));

  const std::string value0 = "blog-blob-value-zero";
  const std::string value1 = "blog-blob-value-one";
  ASSERT_OK(db->Put(WriteOptions(), "key0", value0));
  ASSERT_OK(db->Put(WriteOptions(), "key1", value1));

  FlushOptions flush_opts;
  flush_opts.wait = true;
  ASSERT_OK(db->Flush(flush_opts));
  db.reset();

  std::vector<std::string> blob_files;
  ASSERT_OK(GetBlobFiles(opts.env, dbname, &blob_files));
  ASSERT_EQ(blob_files.size(), 1U);
  const std::string blob_path = dbname + "/" + blob_files.front();

  char arg0[] = "./ldb";
  char arg1[] = "dump";
  std::string arg2 = "--path=" + blob_path;
  char arg3[] = "--dump_uncompressed_blobs";
  char* argv[] = {arg0, arg1, const_cast<char*>(arg2.c_str()), arg3};

  ::testing::internal::CaptureStdout();
  const int rc =
      LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr);
  const std::string output = ::testing::internal::GetCapturedStdout();

  ASSERT_EQ(rc, 0);
  ASSERT_NE(output.find("Blog blob file header"), std::string::npos);
  ASSERT_NE(output.find("Keys are not stored in blog-format blob files"),
            std::string::npos);
  ASSERT_NE(output.find("Read blob record with offset"), std::string::npos);
  ASSERT_NE(output.find("Read auxiliary body record with offset"),
            std::string::npos);
  ASSERT_NE(output.find(value0), std::string::npos);
  ASSERT_NE(output.find(value1), std::string::npos);
  ASSERT_NE(output.find("Blog blob file footer"), std::string::npos);
  ASSERT_NE(output.find("blobCount : 2"), std::string::npos);
  ASSERT_NE(output.find("Summary:"), std::string::npos);
  ASSERT_NE(output.find("total blob records: 2"), std::string::npos);
  ASSERT_NE(output.find("total auxiliary body records: 2"), std::string::npos);
  ASSERT_EQ(output.find("total key size"), std::string::npos);
}

// Compressed blob records of a blog blob file are decoded through the
// manager its header declares in BlobCompressionCompatibilityName.
TEST_F(LdbCmdTest, DumpCompressedBlogBlobFile) {
  CompressionType compression = kNoCompression;
  for (CompressionType candidate : {kSnappyCompression, kLZ4Compression, kZSTD,
                                    kZlibCompression, kBZip2Compression}) {
    if (CompressionTypeSupported(candidate)) {
      compression = candidate;
      break;
    }
  }
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("This test requires a supported blob compression");
    return;
  }

  Options opts;
  opts.env = Env::Default();
  opts.create_if_missing = true;
  opts.enable_blob_files = true;
  opts.min_blob_size = 0;
  opts.use_blog_format_for_blobs = true;
  opts.blob_compression_type = compression;
  opts.disable_auto_compactions = true;

  const std::string dbname = test::PerThreadDBPath(opts.env, "ldb_cmd_test");
  ASSERT_OK(DestroyDB(dbname, opts));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(opts, dbname, &db));
  const std::string value0 = std::string(500, 'a') + "-blog-blob-value-zero";
  const std::string value1 = std::string(500, 'b') + "-blog-blob-value-one";
  ASSERT_OK(db->Put(WriteOptions(), "key0", value0));
  ASSERT_OK(db->Put(WriteOptions(), "key1", value1));
  ASSERT_OK(db->Flush(FlushOptions()));
  db.reset();

  std::vector<std::string> blob_files;
  ASSERT_OK(GetBlobFiles(opts.env, dbname, &blob_files));
  ASSERT_EQ(blob_files.size(), 1U);
  const std::string blob_path = dbname + "/" + blob_files.front();

  char arg0[] = "./ldb";
  char arg1[] = "dump";
  std::string arg2 = "--path=" + blob_path;
  char arg3[] = "--dump_uncompressed_blobs";
  char* argv[] = {arg0, arg1, const_cast<char*>(arg2.c_str()), arg3};

  ::testing::internal::CaptureStdout();
  const int rc =
      LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr);
  const std::string output = ::testing::internal::GetCapturedStdout();

  ASSERT_EQ(rc, 0);
  ASSERT_NE(output.find(value0), std::string::npos);
  ASSERT_NE(output.find(value1), std::string::npos);
  ASSERT_NE(output.find("total blob records: 2"), std::string::npos);
}

TEST_F(LdbCmdTest, DumpCompressedLegacyBlobSummary) {
  CompressionType compression = kNoCompression;
  for (CompressionType candidate : {kSnappyCompression, kLZ4Compression, kZSTD,
                                    kZlibCompression, kBZip2Compression}) {
    if (CompressionTypeSupported(candidate)) {
      compression = candidate;
      break;
    }
  }
  if (compression == kNoCompression) {
    ROCKSDB_GTEST_SKIP("This test requires a supported blob compression");
    return;
  }

  Options opts;
  opts.env = Env::Default();
  opts.create_if_missing = true;
  opts.enable_blob_files = true;
  opts.min_blob_size = 0;
  opts.use_blog_format_for_blobs = false;
  opts.blob_compression_type = compression;
  opts.disable_auto_compactions = true;
  const std::string dbname =
      test::PerThreadDBPath(opts.env, "ldb_legacy_blob_summary");
  ASSERT_OK(DestroyDB(dbname, opts));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(opts, dbname, &db));
  const std::string value(1000, 'v');
  ASSERT_OK(db->Put(WriteOptions(), "key", value));
  FlushOptions flush_opts;
  flush_opts.wait = true;
  ASSERT_OK(db->Flush(flush_opts));
  ColumnFamilyMetaData metadata;
  db->GetColumnFamilyMetaData(&metadata);
  ASSERT_EQ(metadata.blob_files.size(), 1U);
  ASSERT_LT(metadata.blob_files.front().total_blob_bytes, value.size());
  db.reset();

  std::vector<std::string> blob_files;
  ASSERT_OK(GetBlobFiles(opts.env, dbname, &blob_files));
  ASSERT_EQ(blob_files.size(), 1U);
  blob_db::BlobDumpTool tool;
  using DisplayType = blob_db::BlobDumpTool::DisplayType;
  ::testing::internal::CaptureStdout();
  const Status status =
      tool.Run(dbname + "/" + blob_files.front(), DisplayType::kNone,
               DisplayType::kNone, DisplayType::kNone, /*show_summary=*/true);
  const std::string output = ::testing::internal::GetCapturedStdout();
  ASSERT_OK(status);
  ASSERT_NE(output.find("total raw blob size: " + std::to_string(value.size())),
            std::string::npos);
  ASSERT_EQ(output.find(value), std::string::npos);
}

TEST_F(LdbCmdTest, OptionParsing) {
  // test parsing flags
  Options opts;
  opts.env = TryLoadCustomOrDefaultEnv();
  {
    std::vector<std::string> args;
    args.emplace_back("scan");
    args.emplace_back("--ttl");
    args.emplace_back("--timestamp");
    LDBCommand* command = ROCKSDB_NAMESPACE::LDBCommand::InitFromCmdLineArgs(
        args, opts, LDBOptions(), nullptr);
    const std::vector<std::string> flags = command->TEST_GetFlags();
    EXPECT_EQ(flags.size(), 2);
    EXPECT_EQ(flags[0], "ttl");
    EXPECT_EQ(flags[1], "timestamp");
    delete command;
  }
  // test parsing options which contains equal sign in the option value
  {
    std::vector<std::string> args;
    args.emplace_back("scan");
    args.emplace_back("--db=/dev/shm/ldbtest/");
    args.emplace_back(
        "--from='abcd/efg/hijk/lmn/"
        "opq:__rst.uvw.xyz?a=3+4+bcd+efghi&jk=lm_no&pq=rst-0&uv=wx-8&yz=a&bcd_"
        "ef=gh.ijk'");
    LDBCommand* command = ROCKSDB_NAMESPACE::LDBCommand::InitFromCmdLineArgs(
        args, opts, LDBOptions(), nullptr);
    const std::map<std::string, std::string> option_map =
        command->TEST_GetOptionMap();
    EXPECT_EQ(option_map.at("db"), "/dev/shm/ldbtest/");
    EXPECT_EQ(option_map.at("from"),
              "'abcd/efg/hijk/lmn/"
              "opq:__rst.uvw.xyz?a=3+4+bcd+efghi&jk=lm_no&pq=rst-0&uv=wx-8&yz="
              "a&bcd_ef=gh.ijk'");
    delete command;
  }
}

TEST_F(LdbCmdTest, ListFileTombstone) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DB::Open(opts, dbname, &db));

  WriteOptions wopts;
  ASSERT_OK(db->Put(wopts, "foo", "1"));
  ASSERT_OK(db->Put(wopts, "bar", "2"));

  FlushOptions fopts;
  fopts.wait = true;
  ASSERT_OK(db->Flush(fopts));

  ASSERT_OK(db->DeleteRange(wopts, db->DefaultColumnFamily(), "foo", "foo2"));
  ASSERT_OK(db->DeleteRange(wopts, db->DefaultColumnFamily(), "bar", "foo2"));
  ASSERT_OK(db->Flush(fopts));

  db.reset();

  {
    char arg1[] = "./ldb";
    char arg2[1024];
    snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
    char arg3[] = "list_file_range_deletes";
    char* argv[] = {arg1, arg2, arg3};

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "ListFileRangeDeletesCommand::DoCommand:BeforePrint", [&](void* arg) {
          std::string* out_str = static_cast<std::string*>(arg);

          // Count number of tombstones printed
          int num_tb = 0;
          const std::string kFingerprintStr = "start: ";
          auto offset = out_str->find(kFingerprintStr);
          while (offset != std::string::npos) {
            num_tb++;
            offset =
                out_str->find(kFingerprintStr, offset + kFingerprintStr.size());
          }
          EXPECT_EQ(2, num_tb);
        });
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_EQ(
        0, LDBCommandRunner::RunCommand(3, argv, opts, LDBOptions(), nullptr));

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  }

  // Test the case of limiting tombstones
  {
    char arg1[] = "./ldb";
    char arg2[1024];
    snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
    char arg3[] = "list_file_range_deletes";
    char arg4[] = "--max_keys=1";
    char* argv[] = {arg1, arg2, arg3, arg4};

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->SetCallBack(
        "ListFileRangeDeletesCommand::DoCommand:BeforePrint", [&](void* arg) {
          std::string* out_str = static_cast<std::string*>(arg);

          // Count number of tombstones printed
          int num_tb = 0;
          const std::string kFingerprintStr = "start: ";
          auto offset = out_str->find(kFingerprintStr);
          while (offset != std::string::npos) {
            num_tb++;
            offset =
                out_str->find(kFingerprintStr, offset + kFingerprintStr.size());
          }
          EXPECT_EQ(1, num_tb);
        });
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_EQ(
        0, LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->ClearAllCallBacks();
    ROCKSDB_NAMESPACE::SyncPoint::GetInstance()->DisableProcessing();
  }
}

TEST_F(LdbCmdTest, DisableConsistencyChecks) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");

  {
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(opts, dbname, &db));

    WriteOptions wopts;
    FlushOptions fopts;
    fopts.wait = true;

    ASSERT_OK(db->Put(wopts, "foo1", "1"));
    ASSERT_OK(db->Put(wopts, "bar1", "2"));
    ASSERT_OK(db->Flush(fopts));

    ASSERT_OK(db->Put(wopts, "foo2", "3"));
    ASSERT_OK(db->Put(wopts, "bar2", "4"));
    ASSERT_OK(db->Flush(fopts));
  }

  {
    char arg1[] = "./ldb";
    char arg2[1024];
    snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
    char arg3[] = "checkconsistency";
    char* argv[] = {arg1, arg2, arg3};

    SyncPoint::GetInstance()->SetCallBack(
        "Version::PrepareAppend:forced_check", [&](void* arg) {
          bool* forced = static_cast<bool*>(arg);
          ASSERT_TRUE(*forced);
        });
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_EQ(
        0, LDBCommandRunner::RunCommand(3, argv, opts, LDBOptions(), nullptr));

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
  }
  {
    char arg1[] = "./ldb";
    char arg2[1024];
    snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
    char arg3[] = "scan";
    char* argv[] = {arg1, arg2, arg3};

    SyncPoint::GetInstance()->SetCallBack(
        "Version::PrepareAppend:forced_check", [&](void* arg) {
          bool* forced = static_cast<bool*>(arg);
          ASSERT_TRUE(*forced);
        });
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_EQ(
        0, LDBCommandRunner::RunCommand(3, argv, opts, LDBOptions(), nullptr));

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
  }
  {
    char arg1[] = "./ldb";
    char arg2[1024];
    snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
    char arg3[] = "scan";
    char arg4[] = "--disable_consistency_checks";
    char* argv[] = {arg1, arg2, arg3, arg4};

    SyncPoint::GetInstance()->SetCallBack(
        "ColumnFamilyData::ColumnFamilyData", [&](void* arg) {
          ColumnFamilyOptions* cfo = static_cast<ColumnFamilyOptions*>(arg);
          ASSERT_FALSE(cfo->force_consistency_checks);
        });
    SyncPoint::GetInstance()->EnableProcessing();

    ASSERT_EQ(
        0, LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

    SyncPoint::GetInstance()->ClearAllCallBacks();
    SyncPoint::GetInstance()->DisableProcessing();
  }
}

TEST_F(LdbCmdTest, TestBadDbPath) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s/.no_such_dir", dbname.c_str());
  char arg3[1024];
  snprintf(arg3, sizeof(arg3), "create_column_family");
  char arg4[] = "bad cf";
  char* argv[] = {arg1, arg2, arg3, arg4};

  ASSERT_EQ(1,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));
  snprintf(arg3, sizeof(arg3), "drop_column_family");
  ASSERT_EQ(1,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));
}
namespace {
class WrappedEnv : public EnvWrapper {
 public:
  explicit WrappedEnv(Env* t) : EnvWrapper(t) {}
  static const char* kClassName() { return "WrappedEnv"; }
  const char* Name() const override { return kClassName(); }
};
}  // namespace
TEST_F(LdbCmdTest, LoadCFOptionsAndOverride) {
  // Env* base_env = TryLoadCustomOrDefaultEnv();
  // std::unique_ptr<Env> env(NewMemEnv(base_env));
  std::unique_ptr<Env> env(new WrappedEnv(Env::Default()));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DestroyDB(dbname, opts));
  ASSERT_OK(DB::Open(opts, dbname, &db));

  ColumnFamilyHandle* cf_handle;
  ColumnFamilyOptions cf_opts;
  cf_opts.num_levels = 20;
  ASSERT_OK(db->CreateColumnFamily(cf_opts, "cf1", &cf_handle));

  delete cf_handle;
  db.reset();

  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
  char arg3[] = "put";
  char arg4[] = "key1";
  char arg5[] = "value1";
  char arg6[] = "--try_load_options";
  char arg7[] = "--column_family=cf1";
  char arg8[] = "--write_buffer_size=268435456";
  char* argv[] = {arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(8, argv, opts, LDBOptions(), nullptr));

  ConfigOptions config_opts;
  Options options;
  std::vector<ColumnFamilyDescriptor> column_families;
  config_opts.env = env.get();
  ASSERT_OK(LoadLatestOptions(config_opts, dbname, &options, &column_families));
  ASSERT_EQ(column_families.size(), 2);
  ASSERT_EQ(options.num_levels, opts.num_levels);
  ASSERT_EQ(column_families[1].options.num_levels, cf_opts.num_levels);
  ASSERT_EQ(column_families[1].options.write_buffer_size, 268435456);
}

TEST_F(LdbCmdTest, UnsafeRemoveSstFile) {
  Options opts;
  opts.level0_file_num_compaction_trigger = 10;
  opts.create_if_missing = true;

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(Env::Default(), "ldb_cmd_test");
  ASSERT_OK(DestroyDB(dbname, opts));
  ASSERT_OK(DB::Open(opts, dbname, &db));

  // Create three SST files
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), std::to_string(i), std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));
  }

  // Determine which is the "middle" one
  std::vector<LiveFileMetaData> sst_files;
  db->GetLiveFilesMetaData(&sst_files);

  std::vector<uint64_t> numbers;
  numbers.reserve(sst_files.size());
  for (auto& f : sst_files) {
    numbers.push_back(f.file_number);
  }
  ASSERT_EQ(numbers.size(), 3);
  std::sort(numbers.begin(), numbers.end());
  uint64_t to_remove = numbers[1];

  // Close for unsafe_remove_sst_file
  db.reset();

  char arg1[] = "./ldb";
  char arg2[1024];
  snprintf(arg2, sizeof(arg2), "--db=%s", dbname.c_str());
  char arg3[] = "unsafe_remove_sst_file";
  char arg4[20];
  snprintf(arg4, sizeof(arg4), "%" PRIu64, to_remove);
  char* argv[] = {arg1, arg2, arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  // Re-open, and verify with Get that middle file is gone
  ASSERT_OK(DB::Open(opts, dbname, &db));

  std::string val;
  ASSERT_OK(db->Get(ReadOptions(), "0", &val));
  ASSERT_EQ(val, "0");

  ASSERT_OK(db->Get(ReadOptions(), "2", &val));
  ASSERT_EQ(val, "2");

  ASSERT_TRUE(db->Get(ReadOptions(), "1", &val).IsNotFound());

  // Now with extra CF, two more files
  ColumnFamilyHandle* cf_handle;
  ColumnFamilyOptions cf_opts;
  ASSERT_OK(db->CreateColumnFamily(cf_opts, "cf1", &cf_handle));
  for (size_t i = 3; i < 5; ++i) {
    ASSERT_OK(db->Put(WriteOptions(), cf_handle, std::to_string(i),
                      std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions(), cf_handle));
  }

  // Determine which is the "last" one
  sst_files.clear();
  db->GetLiveFilesMetaData(&sst_files);

  numbers.clear();
  for (auto& f : sst_files) {
    numbers.push_back(f.file_number);
  }
  ASSERT_EQ(numbers.size(), 4);
  std::sort(numbers.begin(), numbers.end());
  to_remove = numbers.back();

  // Close for unsafe_remove_sst_file
  delete cf_handle;
  db.reset();

  snprintf(arg4, sizeof(arg4), "%" PRIu64, to_remove);
  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  std::vector<ColumnFamilyDescriptor> cfds = {{kDefaultColumnFamilyName, opts},
                                              {"cf1", cf_opts}};
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DB::Open(opts, dbname, cfds, &handles, &db));

  ASSERT_OK(db->Get(ReadOptions(), handles[1], "3", &val));
  ASSERT_EQ(val, "3");

  ASSERT_TRUE(db->Get(ReadOptions(), handles[1], "4", &val).IsNotFound());

  ASSERT_OK(db->Get(ReadOptions(), handles[0], "0", &val));
  ASSERT_EQ(val, "0");

  // Determine which is the "first" one (most likely to be opened in recovery)
  sst_files.clear();
  db->GetLiveFilesMetaData(&sst_files);

  numbers.clear();
  for (auto& f : sst_files) {
    numbers.push_back(f.file_number);
  }
  ASSERT_EQ(numbers.size(), 3);
  std::sort(numbers.begin(), numbers.end());
  to_remove = numbers.front();

  // This time physically delete the file before unsafe_remove
  {
    std::string f = dbname + "/" + MakeTableFileName(to_remove);
    ASSERT_OK(Env::Default()->DeleteFile(f));
  }

  // Close for unsafe_remove_sst_file
  for (auto& h : handles) {
    delete h;
  }
  db.reset();

  snprintf(arg4, sizeof(arg4), "%" PRIu64, to_remove);
  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), nullptr));

  ASSERT_OK(DB::Open(opts, dbname, cfds, &handles, &db));

  ASSERT_OK(db->Get(ReadOptions(), handles[1], "3", &val));
  ASSERT_EQ(val, "3");

  ASSERT_TRUE(db->Get(ReadOptions(), handles[0], "0", &val).IsNotFound());

  for (auto& h : handles) {
    delete h;
  }
  db.reset();
}

TEST_F(LdbCmdTest, FileTemperatureUpdateManifest) {
  auto test_fs = std::make_shared<FileTemperatureTestFS>(FileSystem::Default());
  std::unique_ptr<Env> env(new CompositeEnvWrapper(Env::Default(), test_fs));
  Options opts;
  opts.last_level_temperature = Temperature::kWarm;
  opts.level0_file_num_compaction_trigger = 10;
  opts.create_if_missing = true;
  opts.env = env.get();

  std::unique_ptr<DB> db;
  std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  ASSERT_OK(DestroyDB(dbname, opts));
  ASSERT_OK(DB::Open(opts, dbname, &db));

  std::array<Temperature, 5> kTestTemps = {
      Temperature::kCold, Temperature::kWarm, Temperature::kHot,
      Temperature::kWarm, Temperature::kCold};
  std::map<uint64_t, Temperature> number_to_temp;
  for (size_t i = 0; i < kTestTemps.size(); ++i) {
    ASSERT_OK(db->Put(WriteOptions(), std::to_string(i), std::to_string(i)));
    ASSERT_OK(db->Flush(FlushOptions()));

    std::map<uint64_t, Temperature> current_temps;
    test_fs->CopyCurrentSstFileTemperatures(&current_temps);
    for (auto e : current_temps) {
      if (e.second == Temperature::kUnknown) {
        test_fs->OverrideSstFileTemperature(e.first, kTestTemps[i]);
        number_to_temp[e.first] = kTestTemps[i];
      }
    }
  }

  // Close & reopen
  db.reset();
  test_fs->PopRequestedSstFileTemperatures();
  ASSERT_OK(DB::Open(opts, dbname, &db));

  for (size_t i = 0; i < kTestTemps.size(); ++i) {
    std::string val;
    ASSERT_OK(db->Get(ReadOptions(), std::to_string(i), &val));
    ASSERT_EQ(val, std::to_string(i));
  }

  // Still all unknown
  std::vector<std::pair<uint64_t, Temperature>> requests;
  test_fs->PopRequestedSstFileTemperatures(&requests);
  ASSERT_EQ(requests.size(), kTestTemps.size());
  for (auto& r : requests) {
    ASSERT_EQ(r.second, Temperature::kUnknown);
  }

  // Close for update_manifest
  db.reset();

  std::vector<std::string> args = {"update_manifest", "--db=" + dbname,
                                   "--update_temperatures"};
  std::unique_ptr<LDBCommand> command(LDBCommand::InitFromCmdLineArgs(
      args, opts, LDBOptions(), /*column_families=*/nullptr));
  ASSERT_NE(nullptr, command);
  command->Run();
  ASSERT_TRUE(command->GetExecuteState().IsSucceed());
  ASSERT_EQ("Manifest updates successful",
            command->GetExecuteState().ToString());

  // Re-open, get, and verify manifest temps (based on request)
  test_fs->PopRequestedSstFileTemperatures();
  ASSERT_OK(DB::Open(opts, dbname, &db));

  for (size_t i = 0; i < kTestTemps.size(); ++i) {
    std::string val;
    ASSERT_OK(db->Get(ReadOptions(), std::to_string(i), &val));
    ASSERT_EQ(val, std::to_string(i));
  }

  requests.clear();
  test_fs->PopRequestedSstFileTemperatures(&requests);
  ASSERT_EQ(requests.size(), kTestTemps.size());
  for (auto& r : requests) {
    ASSERT_EQ(r.second, number_to_temp[r.first]);
  }
  db.reset();
}

TEST_F(LdbCmdTest, RenameDbAndLoadOptions) {
  Env* env = TryLoadCustomOrDefaultEnv();
  Options opts;
  opts.env = env;
  opts.create_if_missing = false;

  std::string old_dbname = test::PerThreadDBPath(env, "ldb_cmd_test");
  std::string new_dbname = old_dbname + "_2";
  ASSERT_OK(DestroyDB(old_dbname, opts));
  ASSERT_OK(DestroyDB(new_dbname, opts));

  char old_arg[1024];
  snprintf(old_arg, sizeof(old_arg), "--db=%s", old_dbname.c_str());
  char new_arg[1024];
  snprintf(new_arg, sizeof(old_arg), "--db=%s", new_dbname.c_str());
  const char* argv1[] = {"./ldb",
                         old_arg,
                         "put",
                         "key1",
                         "value1",
                         "--try_load_options",
                         "--create_if_missing"};

  const char* argv2[] = {"./ldb", old_arg, "get", "key1", "--try_load_options"};
  const char* argv3[] = {"./ldb", new_arg,  "put",
                         "key2",  "value2", "--try_load_options"};

  const char* argv4[] = {"./ldb", new_arg, "get", "key1", "--try_load_options"};
  const char* argv5[] = {"./ldb", new_arg, "get", "key2", "--try_load_options"};

  ASSERT_EQ(
      0, LDBCommandRunner::RunCommand(7, argv1, opts, LDBOptions(), nullptr));
  ASSERT_EQ(
      0, LDBCommandRunner::RunCommand(5, argv2, opts, LDBOptions(), nullptr));
  ConfigOptions config_opts;
  Options options;
  std::vector<ColumnFamilyDescriptor> column_families;
  config_opts.env = env;
  ASSERT_OK(
      LoadLatestOptions(config_opts, old_dbname, &options, &column_families));
  ASSERT_EQ(options.wal_dir, "");

  ASSERT_OK(env->RenameFile(old_dbname, new_dbname));
  ASSERT_NE(
      0, LDBCommandRunner::RunCommand(6, argv1, opts, LDBOptions(), nullptr));
  ASSERT_NE(
      0, LDBCommandRunner::RunCommand(5, argv2, opts, LDBOptions(), nullptr));
  ASSERT_EQ(
      0, LDBCommandRunner::RunCommand(6, argv3, opts, LDBOptions(), nullptr));
  ASSERT_EQ(
      0, LDBCommandRunner::RunCommand(5, argv4, opts, LDBOptions(), nullptr));
  ASSERT_EQ(
      0, LDBCommandRunner::RunCommand(5, argv5, opts, LDBOptions(), nullptr));
  ASSERT_OK(DestroyDB(new_dbname, opts));
}

class MyComparator : public Comparator {
 public:
  int Compare(const Slice& a, const Slice& b) const override {
    return a.compare(b);
  }
  void FindShortSuccessor(std::string* /*key*/) const override {}
  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}
  const char* Name() const override { return "my_comparator"; }
};

TEST_F(LdbCmdTest, CustomComparator) {
  Env* env = TryLoadCustomOrDefaultEnv();
  MyComparator my_comparator;
  Options opts;
  opts.env = env;
  opts.create_if_missing = true;
  opts.create_missing_column_families = true;
  opts.comparator = &my_comparator;

  std::string dbname = test::PerThreadDBPath(env, "ldb_cmd_test");
  std::unique_ptr<DB> db;

  std::vector<ColumnFamilyDescriptor> cfds = {
      {kDefaultColumnFamilyName, opts}, {"cf1", opts}, {"cf2", opts}};
  std::vector<ColumnFamilyHandle*> handles;
  ASSERT_OK(DestroyDB(dbname, opts));
  ASSERT_OK(DB::Open(opts, dbname, cfds, &handles, &db));
  ASSERT_OK(db->Put(WriteOptions(), "k1", "v1"));

  for (auto& h : handles) {
    ASSERT_OK(db->DestroyColumnFamilyHandle(h));
  }
  db.reset();

  char arg1[] = "./ldb";
  std::string arg2 = "--db=" + dbname;
  char arg3[] = "get";
  char arg4[] = "k1";
  char* argv[] = {arg1, const_cast<char*>(arg2.c_str()), arg3, arg4};

  ASSERT_EQ(0,
            LDBCommandRunner::RunCommand(4, argv, opts, LDBOptions(), &cfds));
}

namespace {
// Runs ldb with `args` and collects the entries printed by the scan command.
int RunScanCommand(const Options& opts, const std::vector<std::string>& args,
                   std::vector<std::string>* printed) {
  std::vector<const char*> argv = {"./ldb"};
  for (const std::string& arg : args) {
    argv.push_back(arg.c_str());
  }
  printed->clear();
  SyncPoint::GetInstance()->SetCallBack(
      "ScanCommand::DoCommand:BeforePrint",
      [&](void* arg) { printed->push_back(*static_cast<std::string*>(arg)); });
  SyncPoint::GetInstance()->EnableProcessing();
  int ret = LDBCommandRunner::RunCommand(
      static_cast<int>(argv.size()), argv.data(), opts, LDBOptions(), nullptr);
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  return ret;
}

std::string JoinArgs(const std::vector<std::string>& args) {
  std::string joined;
  for (const std::string& arg : args) {
    joined += " " + arg;
  }
  return joined;
}
}  // namespace

TEST_F(LdbCmdTest, ScanSeekForPrev) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;
  opts.create_missing_column_families = true;
  // Cut output files at each 2-byte key prefix so that the range tombstone
  // below spans several bottommost files.
  opts.sst_partitioner_factory = NewSstPartitionerFixedPrefixFactory(2);
  // Only the explicit CompactRange() calls below may rewrite files. Otherwise,
  // once the snapshot is released, a later SuperVersion install can schedule
  // a bottommost compaction that drops the covered keys and the tombstone.
  opts.disable_auto_compactions = true;

  const std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  const std::vector<std::string> cf_names = {kDefaultColumnFamilyName, "cf1"};
  {
    std::vector<ColumnFamilyDescriptor> cfds;
    cfds.reserve(cf_names.size());
    for (const std::string& cf_name : cf_names) {
      cfds.emplace_back(cf_name, opts);
    }
    std::vector<ColumnFamilyHandle*> handles;
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(opts, dbname, cfds, &handles, &db));
    // Rewrite the bottommost files instead of trivially moving them there.
    CompactRangeOptions force_bottommost;
    force_bottommost.bottommost_level_compaction =
        BottommostLevelCompaction::kForce;
    for (ColumnFamilyHandle* cfh : handles) {
      for (const char* key : {"ka1", "ka2", "kb1", "kc1", "kc2"}) {
        ASSERT_OK(
            db->Put(WriteOptions(), cfh, key, cfh->GetName() + "_" + key));
      }
      ASSERT_OK(db->Flush(FlushOptions(), cfh));
      ASSERT_OK(db->CompactRange(force_bottommost, cfh, nullptr, nullptr));
      // The bottommost compaction zeroed every sequence number.
      std::vector<KeyVersion> key_versions;
      ASSERT_OK(GetAllKeyVersions(db.get(), cfh, OptSlice(), OptSlice(),
                                  /*max_num_ikeys=*/100, &key_versions));
      std::vector<std::string> versions;
      for (const KeyVersion& key_version : key_versions) {
        versions.push_back(key_version.user_key + "@" +
                           std::to_string(key_version.sequence));
      }
      ASSERT_EQ(std::vector<std::string>(
                    {"ka1@0", "ka2@0", "kb1@0", "kc1@0", "kc2@0"}),
                versions);
      // The snapshot keeps the covered keys through the compaction below, so
      // they stay in the bottommost files next to the range tombstone.
      const Snapshot* snapshot = db->GetSnapshot();
      ASSERT_OK(db->DeleteRange(WriteOptions(), cfh, "ka2", "kc2"));
      ASSERT_OK(db->Flush(FlushOptions(), cfh));
      ASSERT_OK(db->CompactRange(force_bottommost, cfh, nullptr, nullptr));
      db->ReleaseSnapshot(snapshot);
    }

    // After all setup, in each CF the three files (one per key prefix) are all
    // in the bottommost level, each holds a fragment of the range tombstone,
    // and together they still hold all five point keys, including the three
    // covered ones.
    for (ColumnFamilyHandle* cfh : handles) {
      SCOPED_TRACE(cfh->GetName());
      ColumnFamilyMetaData cf_meta;
      db->GetColumnFamilyMetaData(cfh, &cf_meta);
      ASSERT_EQ(3, cf_meta.file_count);
      ASSERT_EQ(3, cf_meta.levels.back().files.size());
      TablePropertiesCollection table_props;
      ASSERT_OK(db->GetPropertiesOfAllTables(cfh, &table_props));
      std::vector<uint64_t> num_point_entries;
      for (const auto& file_and_props : table_props) {
        const TableProperties& props = *file_and_props.second;
        ASSERT_EQ(1, props.num_range_deletions);
        num_point_entries.push_back(props.num_entries -
                                    props.num_range_deletions);
      }
      std::sort(num_point_entries.begin(), num_point_entries.end());
      ASSERT_EQ(std::vector<uint64_t>({1, 2, 2}), num_point_entries);
    }
    for (ColumnFamilyHandle* cfh : handles) {
      ASSERT_OK(db->DestroyColumnFamilyHandle(cfh));
    }
  }

  struct ScanCase {
    std::vector<std::string> args;
    std::vector<std::string> expected_keys;
  };
  // ka2, kb1 and kc1 are covered by the range tombstone [ka2, kc2).
  const std::vector<ScanCase> cases = {
      // SeekForPrev()
      {{"--from=kb1", "--seek_for_prev", "--max_keys=1"}, {"ka1"}},
      {{"--from=kc1", "--seek_for_prev", "--max_keys=1"}, {"ka1"}},
      {{"--from=kc2", "--seek_for_prev", "--max_keys=1"}, {"kc2"}},
      {{"--from=ka0", "--seek_for_prev"}, {}},
      // SeekForPrev() then Next()
      {{"--from=kb1", "--seek_for_prev"}, {"ka1", "kc2"}},
      {{"--from=kb1", "--seek_for_prev", "--to=kc2"}, {"ka1"}},
      // SeekForPrev() then Prev()
      {{"--from=kz", "--seek_for_prev", "--reverse"}, {"kc2", "ka1"}},
      {{"--from=kc1", "--seek_for_prev", "--reverse"}, {"ka1"}},
      // Seek() then Next() or Prev()
      {{"--from=kb1", "--max_keys=1"}, {"kc2"}},
      {{"--from=kb1", "--reverse"}, {"kc2", "ka1"}},
      // SeekToLast() then Prev()
      {{"--reverse"}, {"kc2", "ka1"}},
      {{"--reverse", "--max_keys=1"}, {"kc2"}},
      // Valued switch forms
      {{"--from=kb1", "--seek_for_prev=true", "--max_keys=1"}, {"ka1"}},
      {{"--from=kb1", "--seek_for_prev=false", "--max_keys=1"}, {"kc2"}},
      {{"--reverse=true", "--max_keys=1"}, {"kc2"}},
      {{"--reverse=false", "--max_keys=1"}, {"ka1"}},
      // A repeated valued form keeps its last value, as for other options.
      {{"--reverse=true", "--reverse=false", "--max_keys=1"}, {"ka1"}},
  };
  std::vector<std::string> printed;
  for (const std::string& cf_name : cf_names) {
    for (const ScanCase& scan_case : cases) {
      std::vector<std::string> args = {"--db=" + dbname, "scan",
                                       "--column_family=" + cf_name};
      args.insert(args.end(), scan_case.args.begin(), scan_case.args.end());
      SCOPED_TRACE(JoinArgs(args));
      std::vector<std::string> expected;
      expected.reserve(scan_case.expected_keys.size());
      for (const std::string& key : scan_case.expected_keys) {
        expected.push_back(key + " ==> " + cf_name + "_" + key);
      }
      ASSERT_EQ(0, RunScanCommand(opts, args, &printed));
      ASSERT_EQ(expected, printed);
    }
  }

  // Hex keys and values
  ASSERT_EQ(
      0, RunScanCommand(opts,
                        {"--db=" + dbname, "scan", "--key_hex",
                         "--from=0x6B6331", "--seek_for_prev", "--max_keys=1"},
                        &printed));
  ASSERT_EQ(std::vector<std::string>({"0x6B6131 ==> default_ka1"}), printed);
  ASSERT_EQ(
      0, RunScanCommand(opts,
                        {"--db=" + dbname, "scan", "--hex", "--from=0x6B6332",
                         "--seek_for_prev", "--reverse"},
                        &printed));
  ASSERT_EQ(std::vector<std::string>({"0x6B6332 ==> 0x64656661756C745F6B6332",
                                      "0x6B6131 ==> 0x64656661756C745F6B6131"}),
            printed);

  // Invalid switch values and combinations fail without scanning.
  const std::vector<std::vector<std::string>> invalid_args = {
      {"--seek_for_prev"},
      {"--seek_for_prev=true"},
      {"--from=kb1", "--seek_for_prev=yes"},
      {"--reverse", "--to=kc2"},
      {"--reverse=true", "--to=kc2"},
      {"--reverse=1"},
      // Malformed values
      {"--reverse="},
      {"--reverse=true="},
      {"--from=kb1", "--seek_for_prev="},
      // Bare and valued forms mixed
      {"--reverse", "--reverse=bad"},
      {"--reverse", "--reverse=false"},
      {"--reverse=false", "--reverse"},
      {"--from=kb1", "--seek_for_prev", "--seek_for_prev=true"},
  };
  for (const std::vector<std::string>& extra_args : invalid_args) {
    std::vector<std::string> args = {"--db=" + dbname, "scan"};
    args.insert(args.end(), extra_args.begin(), extra_args.end());
    SCOPED_TRACE(JoinArgs(args));
    ASSERT_EQ(1, RunScanCommand(opts, args, &printed));
    ASSERT_TRUE(printed.empty());
  }
}

TEST_F(LdbCmdTest, ScanBackwardModesWithUnsupportedTableFormats) {
  Env* env = TryLoadCustomOrDefaultEnv();
  const std::string dbname = test::PerThreadDBPath(env, "ldb_cmd_test");
  for (const bool cuckoo : {false, true}) {
    SCOPED_TRACE(cuckoo ? "CuckooTable" : "PlainTable");
    Options opts;
    opts.env = env;
    opts.create_if_missing = true;
    opts.allow_mmap_reads = true;
    // Total-order PlainTable, so that a total-order scan can Seek() it.
    PlainTableOptions plain_table_options;
    plain_table_options.hash_table_ratio = 0;
    plain_table_options.bloom_bits_per_key = 0;
    opts.table_factory.reset(cuckoo
                                 ? NewCuckooTableFactory()
                                 : NewPlainTableFactory(plain_table_options));
    ASSERT_OK(DestroyDB(dbname, opts));
    {
      std::unique_ptr<DB> db;
      ASSERT_OK(DB::Open(opts, dbname, &db));
      for (const char* key : {"a", "b", "c"}) {
        ASSERT_OK(db->Put(WriteOptions(), key, std::string("v") + key));
      }
      ASSERT_OK(db->Flush(FlushOptions()));
    }

    // Default options, so that ldb takes the table factory from the OPTIONS
    // file.
    Options ldb_opts;
    ldb_opts.env = env;
    std::vector<std::string> printed;
    ASSERT_EQ(0,
              RunScanCommand(ldb_opts, {"--db=" + dbname, "scan"}, &printed));
    ASSERT_EQ(std::vector<std::string>({"a ==> va", "b ==> vb", "c ==> vc"}),
              printed);
    ASSERT_EQ(0,
              RunScanCommand(ldb_opts, {"--db=" + dbname, "scan", "--from=b"},
                             &printed));
    ASSERT_EQ(std::vector<std::string>({"b ==> vb", "c ==> vc"}), printed);

    const std::vector<std::vector<std::string>> backward_args = {
        {"--from=b", "--seek_for_prev"},
        {"--reverse"},
        {"--from=b", "--reverse"},
    };
    for (const std::vector<std::string>& extra_args : backward_args) {
      std::vector<std::string> args = {"--db=" + dbname, "scan"};
      args.insert(args.end(), extra_args.begin(), extra_args.end());
      SCOPED_TRACE(JoinArgs(args));
      ASSERT_EQ(1, RunScanCommand(ldb_opts, args, &printed));
      ASSERT_TRUE(printed.empty());
    }
    ASSERT_OK(DestroyDB(dbname, opts));
  }
}

TEST_F(LdbCmdTest, ScanSeekForPrevWithTimestamp) {
  Env* base_env = TryLoadCustomOrDefaultEnv();
  std::unique_ptr<Env> env(NewMemEnv(base_env));
  Options opts;
  opts.env = env.get();
  opts.create_if_missing = true;
  opts.comparator = BytewiseComparatorWithU64Ts();

  const std::string dbname = test::PerThreadDBPath(env.get(), "ldb_cmd_test");
  {
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(opts, dbname, &db));
    std::string ts;
    ASSERT_OK(db->Put(WriteOptions(), "a", EncodeU64Ts(10, &ts), "a@10"));
    ASSERT_OK(db->Put(WriteOptions(), "b", EncodeU64Ts(10, &ts), "b@10"));
    ASSERT_OK(db->Put(WriteOptions(), "b", EncodeU64Ts(20, &ts), "b@20"));
    ASSERT_OK(db->Put(WriteOptions(), "c", EncodeU64Ts(20, &ts), "c@20"));
  }

  std::vector<std::string> printed;
  // c@20 is not visible at timestamp 15.
  ASSERT_EQ(0, RunScanCommand(opts,
                              {"--db=" + dbname, "scan", "--read_timestamp=15",
                               "--from=c", "--seek_for_prev"},
                              &printed));
  ASSERT_EQ(std::vector<std::string>({"b|timestamp:10 ==> b@10"}), printed);
  ASSERT_EQ(0, RunScanCommand(opts,
                              {"--db=" + dbname, "scan", "--read_timestamp=25",
                               "--from=c", "--seek_for_prev", "--reverse"},
                              &printed));
  ASSERT_EQ(std::vector<std::string>({"c|timestamp:20 ==> c@20",
                                      "b|timestamp:20 ==> b@20",
                                      "a|timestamp:10 ==> a@10"}),
            printed);
  // A column family with user-defined timestamps requires --read_timestamp.
  ASSERT_EQ(1,
            RunScanCommand(
                opts, {"--db=" + dbname, "scan", "--from=c", "--seek_for_prev"},
                &printed));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
