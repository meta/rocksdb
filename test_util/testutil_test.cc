//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "test_util/testutil.h"

#include <cstdlib>

#include "file/file_util.h"
#include "gtest/gtest.h"
#include "port/stack_trace.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {

void CreateFile(Env* env, const std::string& path) {
  std::unique_ptr<WritableFile> f;
  ASSERT_OK(env->NewWritableFile(path, &f, EnvOptions()));
  f->Close();
}

TEST(TestUtil, DestroyDirRecursively) {
  auto env = Env::Default();
  // test_util/file
  //          /dir
  //          /dir/file
  std::string test_dir = test::PerThreadDBPath("test_util");
  ASSERT_OK(env->CreateDir(test_dir));
  CreateFile(env, test_dir + "/file");
  ASSERT_OK(env->CreateDir(test_dir + "/dir"));
  CreateFile(env, test_dir + "/dir/file");

  ASSERT_OK(DestroyDir(env, test_dir));
  auto s = env->FileExists(test_dir);
  ASSERT_TRUE(s.IsNotFound());
}

#ifdef OS_LINUX
namespace {
constexpr char kKilledChildEnv[] = "ROCKSDB_TESTUTIL_KILLED_CHILD";

// Sets an environment variable for the scope's lifetime, then restores the
// previous value.
class ScopedSetEnv {
 public:
  ScopedSetEnv(const char* name, const char* value) : name_(name) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    const char* const old_value = getenv(name);
    had_old_value_ = old_value != nullptr;
    if (had_old_value_) {
      old_value_ = old_value;
    }
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    EXPECT_EQ(setenv(name, value, /*overwrite=*/1), 0);
  }
  ~ScopedSetEnv() {
    if (had_old_value_) {
      // NOLINTNEXTLINE(concurrency-mt-unsafe)
      EXPECT_EQ(setenv(name_, old_value_.c_str(), /*overwrite=*/1), 0);
    } else {
      // NOLINTNEXTLINE(concurrency-mt-unsafe)
      EXPECT_EQ(unsetenv(name_), 0);
    }
  }
  ScopedSetEnv(const ScopedSetEnv&) = delete;
  ScopedSetEnv& operator=(const ScopedSetEnv&) = delete;
  ScopedSetEnv(ScopedSetEnv&&) = delete;
  ScopedSetEnv& operator=(ScopedSetEnv&&) = delete;

 private:
  const char* const name_;
  std::string old_value_;
  bool had_old_value_ = false;
};
}  // namespace

// Run by KilledChildIgnoresGtestSharding.
TEST(TestUtilKilledChild, Kill) {
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  if (getenv(kKilledChildEnv) == nullptr) {
    ROCKSDB_GTEST_BYPASS("Only runs in a child process");
    return;
  }
  test::KillThisProcess();
}

// With this process's sharding variables, the child's only test would belong
// to the other shard: the child would select no test and exit normally.
TEST(TestUtil, KilledChildIgnoresGtestSharding) {
  ScopedSetEnv total_shards("GTEST_TOTAL_SHARDS", "2");
  ScopedSetEnv shard_index("GTEST_SHARD_INDEX", "1");
  ASSERT_OK(test::RunKilledTestsInChildProcess(
      "TestUtilKilledChild.Kill", std::string(kKilledChildEnv) + "=1"));
}
#endif  // OS_LINUX

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
