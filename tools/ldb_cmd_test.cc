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
#include <memory>
#include <sstream>
#include <utility>

#include "db/blob/blob_relocation_file.h"
#include "db/blob/blob_relocation_manifest.h"
#include "db/column_family.h"
#include "db/db_test_util.h"
#include "db/version_set.h"
#include "db/write_controller.h"
#include "env/composite_env_wrapper.h"
#include "file/filename.h"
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
#include "rocksdb/write_buffer_manager.h"
#include "table/block_based/block_based_table_builder.h"
#include "test_util/sync_point.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "util/file_checksum_helper.h"
#include "util/random.h"

using std::map;
using std::string;
using std::vector;

namespace ROCKSDB_NAMESPACE {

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

TEST_F(LdbCmdTest, DumpRelocationFileDoesNotUseBlobLogDecoder) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_relocation_dump_test");
  ASSERT_OK(options.env->CreateDirIfMissing(dbname));
  const std::string path = BlobFileName(dbname, 1);
  ASSERT_OK(WriteStringToFile(
      options.env,
      Slice(kBlobRelocationFilePrefix, kBlobRelocationFilePrefixSize), path));
  const std::string path_argument = "--path=" + path;
  const char* arguments[] = {"./ldb", "dump", path_argument.c_str()};
  testing::internal::CaptureStdout();
  testing::internal::CaptureStderr();
  const int result = LDBCommandRunner::RunCommand(3, arguments, options,
                                                  LDBOptions(), nullptr);
  const std::string output = testing::internal::GetCapturedStdout();
  const std::string errors = testing::internal::GetCapturedStderr();
  EXPECT_EQ(result, 0);
  EXPECT_NE(output.find("Relocation file (embedded-blob SST)"),
            std::string::npos);
  EXPECT_EQ(errors.find("Corruption"), std::string::npos);
  EXPECT_EQ(errors.find("Failed:"), std::string::npos);
  ASSERT_OK(options.env->DeleteFile(path));
  ASSERT_OK(options.env->DeleteDir(dbname));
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

TEST_F(LdbCmdTest, ManifestDumpPrintsBlobIndirectionSummary) {
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blob_indirection_summary");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  DBImpl* const db_impl = static_cast_with_check<DBImpl>(db.get());
  VersionSet* const version_set = db_impl->GetVersionSet();
  ColumnFamilyData* const cfd = version_set->GetColumnFamilySet()->GetDefault();

  // Writes a relocation file with one value. File number 1 is an example old
  // file: the relocation file lists it as a served file, so a route can send
  // its reads to the relocation file.
  constexpr uint64_t kOldFileNumber = 1;
  db_impl->TEST_LockMutex();
  const uint64_t file_number = version_set->NewFileNumber();
  db_impl->TEST_UnlockMutex();
  Options relocation_options = options;
  relocation_options.cf_paths.emplace_back(dbname, /*target_size=*/0);
  const BlockBasedTableOptions table_options;
  const ImmutableOptions immutable_options(relocation_options);
  const MutableCFOptions mutable_options(relocation_options);
  const std::string path = BlobFileName(dbname, file_number);
  std::unique_ptr<WritableFileWriter> writer;
  ASSERT_OK(WritableFileWriter::Create(options.env->GetFileSystem(), path,
                                       FileOptions(), &writer,
                                       /*dbg=*/nullptr));
  const InternalKeyComparator comparator(BytewiseComparator());
  BlobRelocationTableFileInfo file_info;
  file_info.column_family_id = cfd->GetID();
  file_info.column_family_name = kDefaultColumnFamilyName;
  file_info.db_id = "test-db";
  file_info.db_session_id = "test-session";
  file_info.file_number = file_number;
  std::unique_ptr<BlockBasedTableBuilder> builder;
  ASSERT_OK(NewBlobRelocationTableBuilder(
      immutable_options, mutable_options, table_options, ReadOptions(),
      WriteOptions(), comparator, file_info, writer.get(), &builder));
  ASSERT_OK(builder->AddBlobRelocation(kOldFileNumber,
                                       /*original_value_offset=*/11, "payload",
                                       kNoCompression,
                                       /*record_checksum=*/nullptr));
  ASSERT_OK(builder->AddBlobRelocationServedFile(kOldFileNumber));
  ASSERT_OK(builder->Finish());
  BlobRelocationFileMetadata metadata;
  ASSERT_OK(builder->GetBlobRelocationFileMetadata(&metadata));
  ASSERT_OK(writer->Close(IOOptions(), /*dbg=*/nullptr));
  uint64_t file_size = 0;
  ASSERT_OK(options.env->GetFileSize(path, &file_size));

  VersionEdit edit;
  edit.SetColumnFamily(cfd->GetID());
  edit.SetBlobIndirectionFormatVersion(kBlobIndirectionManifestFormatVersion);
  edit.AddBlobRelocationFile(BlobRelocationFileAddition(
      file_number, file_size, /*checksum_method=*/std::string(),
      /*checksum_value=*/std::string(), metadata.encoded_directory,
      metadata.tail_size));
  edit.SetBlobRelocationRoute(BlobRelocationRoute(kOldFileNumber, file_number));
  db_impl->TEST_LockMutex();
  ASSERT_OK(version_set->LogAndApply(
      cfd, ReadOptions(), WriteOptions(), &edit, db_impl->TEST_Mutex(),
      /*dir_contains_current_file=*/nullptr, /*new_descriptor_log=*/false,
      /*column_family_options=*/nullptr, /*manifest_wcb=*/{},
      /*pre_cb=*/{}));
  // Records the loss of the relocation file, as best_efforts_blob_db_repair
  // does when the file is missing.
  VersionEdit loss;
  loss.SetColumnFamily(cfd->GetID());
  loss.MarkBlobPhysicalFileLost(file_number);
  ASSERT_OK(version_set->LogAndApply(
      cfd, ReadOptions(), WriteOptions(), &loss, db_impl->TEST_Mutex(),
      /*dir_contains_current_file=*/nullptr, /*new_descriptor_log=*/false,
      /*column_family_options=*/nullptr, /*manifest_wcb=*/{},
      /*pre_cb=*/{}));
  db_impl->TEST_UnlockMutex();
  db.reset();

  const std::string db_argument = "--db=" + dbname;
  const char* arguments[] = {"./ldb", db_argument.c_str(), "manifest_dump"};
  testing::internal::CaptureStdout();
  const int result =
      LDBCommandRunner::RunCommand(3, arguments, options, LDBOptions(),
                                   /*column_families=*/nullptr);
  const std::string output = testing::internal::GetCapturedStdout();
  ASSERT_EQ(result, 0);
  const std::string expected =
      "--- blob indirection --- format version: " +
      std::to_string(kBlobIndirectionManifestFormatVersion) +
      ", relocation files: 1 (" + std::to_string(file_size) +
      " bytes, 1 values), routes: 1, lost relocation files: 1";
  EXPECT_NE(output.find(expected), std::string::npos) << output;
  EXPECT_NE(output.find("db blob indirection format version " +
                        std::to_string(kBlobIndirectionManifestFormatVersion)),
            std::string::npos)
      << output;
  ASSERT_OK(DestroyDB(dbname, options));
}

TEST_F(LdbCmdTest, ManifestDumpPrintsBlobReferenceMetadata) {
  ColumnFamilyData::TEST_SetAllowBlobIndirection(true);
  Options options;
  options.env = TryLoadCustomOrDefaultEnv();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.enable_blob_indirection = true;
  options.min_blob_size = 0;
  const std::string dbname =
      test::PerThreadDBPath(options.env, "ldb_blob_reference_metadata");
  ASSERT_OK(DestroyDB(dbname, options));
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(options, dbname, &db));
  ASSERT_OK(db->Put(WriteOptions(), "key1", "value1"));
  ASSERT_OK(db->Put(WriteOptions(), "key2", "value2"));
  ASSERT_OK(db->Flush(FlushOptions()));
  // A compaction to L1 always writes exact reference metadata.
  CompactRangeOptions compact_options;
  compact_options.bottommost_level_compaction =
      BottommostLevelCompaction::kForce;
  ASSERT_OK(db->CompactRange(compact_options, nullptr, nullptr));
  db.reset();

  const std::string db_argument = "--db=" + dbname;
  const char* arguments[] = {"./ldb", db_argument.c_str(), "manifest_dump",
                             "--verbose"};
  testing::internal::CaptureStdout();
  const int result =
      LDBCommandRunner::RunCommand(4, arguments, options, LDBOptions(),
                                   /*column_families=*/nullptr);
  const std::string output = testing::internal::GetCapturedStdout();
  ASSERT_EQ(result, 0);
  // The AddFile record of the compaction output.
  EXPECT_NE(
      output.find(
          " blob_references: exact (2 references, 12 stored value bytes)"),
      std::string::npos)
      << output;
  EXPECT_NE(output.find("--- blob reference metadata --- exact SSTs: 1, coarse "
                        "SSTs: 0 (lowest frontier 0), legacy SSTs: 0"),
            std::string::npos)
      << output;
  ASSERT_OK(DestroyDB(dbname, options));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  RegisterCustomObjects(argc, argv);
  return RUN_ALL_TESTS();
}
