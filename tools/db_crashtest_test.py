#!/usr/bin/env python3
#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the COPYING file in the root directory)
#  and the Apache 2.0 License (found in the LICENSE.Apache file in the root directory).

import contextlib
import importlib.util
import io
import os
import random
import random as random_module
import shlex
import shutil
import struct
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest import mock


_DB_CRASHTEST_PATH = os.path.join(os.path.dirname(__file__), "db_crashtest.py")
_FAULT_INJECTION_LOG_PARSER_PATH = os.path.join(
    os.path.dirname(__file__), "fault_injection_log_parser.py"
)
_TEST_DIR_ENV_VAR = "TEST_TMPDIR"
_TEST_EXPECTED_DIR_ENV_VAR = "TEST_TMPDIR_EXPECTED"
_TSAN_OPTIONS_ENV_VAR = "TSAN_OPTIONS"


def load_db_crashtest_module(args=None):
    spec = importlib.util.spec_from_file_location(
        "db_crashtest_under_test", _DB_CRASHTEST_PATH
    )
    module = importlib.util.module_from_spec(spec)
    old_argv = sys.argv[:]
    try:
        sys.argv = [_DB_CRASHTEST_PATH] + list(args or [])
        spec.loader.exec_module(module)
    finally:
        sys.argv = old_argv
    return module


def load_fault_injection_log_parser_module():
    spec = importlib.util.spec_from_file_location(
        "fault_injection_log_parser_under_test", _FAULT_INJECTION_LOG_PARSER_PATH
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def gflags_values(argv, string_flags, environ):
    # A model of how gflags 2.2 sets flag values from a command line. Parsing
    # stops at "--", and arguments that are not flags are skipped. A flag name
    # may use "-" for "_". A flag without "=value" is a string flag, which takes
    # the next argument as its value, even one that starts with "-", if it is
    # in `string_flags`, and otherwise a bool flag, which a "no" prefix sets to
    # false. --flagfile, --fromenv and --tryfromenv set flags at their position
    # in the command line, from a file or from FLAGS_<name> in `environ`.
    string_flags = set(string_flags) | {"flagfile", "fromenv", "tryfromenv"}
    values = {}

    def apply_flag(arg, args):
        body = arg[2:] if arg.startswith("--") else arg[1:]
        name, has_value, value = body.partition("=")
        name = name.replace("-", "_")
        if not has_value:
            if name in string_flags:
                value = next(args, None)
                if value is None:
                    raise ValueError("flag --%s is missing its argument" % name)
            elif name.startswith("no"):
                name, value = name[2:], "false"
            else:
                value = "true"
        values[name] = value
        if name == "flagfile":
            with open(value) as f:
                for line in f:
                    if line.startswith("-"):
                        apply_flag(line.strip(), iter(()))
        elif name in ("fromenv", "tryfromenv"):
            for env_name in value.split(","):
                if "FLAGS_" + env_name in environ:
                    values[env_name] = environ["FLAGS_" + env_name]

    args = iter(argv[1:])
    for arg in args:
        if arg == "--":
            break
        if arg.startswith("-") and arg != "-":
            apply_flag(arg, args)
    return values


def gflags_bool(value):
    return value.lower() in ("1", "t", "true", "y", "yes")


class DBCrashTestTest(unittest.TestCase):
    def setUp(self):
        self.test_tmpdir = tempfile.mkdtemp(prefix="db_crashtest_test_")
        self.expected_dir = os.path.join(
            self.test_tmpdir, "rocksdb_crashtest_expected"
        )
        self.old_test_tmpdir = os.environ.get(_TEST_DIR_ENV_VAR)
        self.old_test_expected_tmpdir = os.environ.get(_TEST_EXPECTED_DIR_ENV_VAR)
        self.old_tsan_options = os.environ.get(_TSAN_OPTIONS_ENV_VAR)
        os.environ[_TEST_DIR_ENV_VAR] = self.test_tmpdir
        os.environ.pop(_TEST_EXPECTED_DIR_ENV_VAR, None)

    def tearDown(self):
        if self.old_test_tmpdir is None:
            os.environ.pop(_TEST_DIR_ENV_VAR, None)
        else:
            os.environ[_TEST_DIR_ENV_VAR] = self.old_test_tmpdir

        if self.old_test_expected_tmpdir is None:
            os.environ.pop(_TEST_EXPECTED_DIR_ENV_VAR, None)
        else:
            os.environ[_TEST_EXPECTED_DIR_ENV_VAR] = self.old_test_expected_tmpdir

        if self.old_tsan_options is None:
            os.environ.pop(_TSAN_OPTIONS_ENV_VAR, None)
        else:
            os.environ[_TSAN_OPTIONS_ENV_VAR] = self.old_tsan_options

        shutil.rmtree(self.test_tmpdir)

    def load_db_crashtest(self, args=None):
        return load_db_crashtest_module(args)

    def register_expected_values_dir_cleanup(self, db_crashtest):
        def cleanup_expected_values_dir():
            if db_crashtest.ev_parent_dir_global:
                shutil.rmtree(
                    db_crashtest.ev_parent_dir_global,
                    ignore_errors=True,
                )

        self.addCleanup(cleanup_expected_values_dir)

    def register_diagnostics_dir_cleanup(self, db_crashtest):
        def cleanup_diagnostics_dir():
            if db_crashtest.diagnostics_dir_global:
                shutil.rmtree(
                    db_crashtest.diagnostics_dir_global,
                    ignore_errors=True,
                )

        self.addCleanup(cleanup_diagnostics_dir)

    def load_fault_injection_log_parser(self):
        return load_fault_injection_log_parser_module()

    def build_params(self, base_params, overrides=None):
        params = dict(base_params)
        params["db"] = self.test_tmpdir
        params["wbm_flush_policy"] = 0
        if overrides:
            params.update(overrides)
        return params

    def build_mode_args(self, test_type="liveness", **overrides):
        args = {
            "test_type": test_type,
            "simple": False,
            "cf_consistency": False,
            "cf_lifecycle": False,
            "txn": False,
            "optimistic_txn": False,
            "test_best_efforts_recovery": False,
            "enable_ts": False,
            "test_multiops_txn": False,
            "test_tiered_storage": False,
            "test_full_external_table": False,
            "test_blob_indirection": False,
            "test_blob_indirection_toggle": False,
            "print_stderr_separately": False,
        }
        args.update(overrides)
        return SimpleNamespace(**args)

    def run_main_with_fake_db_stress(self, db_crashtest):
        # Runs a liveness main() whose workload reaches the wrapper duration,
        # and records the db_stress commands instead of running them.
        workload_calls = []
        cleanup_calls = []

        def fake_execute_cmd(
            cmd, timeout=None, timeout_pstack=False, expected_to_timeout=True
        ):
            workload_calls.append(cmd)
            return (True, -15, "Received signal 15 (Terminated)\n", "", 123)

        def fake_cleanup_call(cmd, env=None):
            cleanup_calls.append(cmd)
            return 0

        db_crashtest.execute_cmd = fake_execute_cmd
        db_crashtest.print_fault_injection_log = lambda pid: None
        with mock.patch.object(
            db_crashtest.subprocess, "call", side_effect=fake_cleanup_call
        ):
            db_crashtest.main()
        return workload_calls, cleanup_calls

    def test_merge_before_filter_profile_selection_and_snapshots(self):
        db_crashtest = self.load_db_crashtest()
        compatible = {
            "enable_compaction_filter": 1,
            "merge_before_compaction_filter": 1,
            "merge_before_filter_remove_deleted": 0,
            "test_batches_snapshots": 0,
            "sync_fault_injection": 0,
            "disable_wal": 0,
            "manual_wal_flush_one_in": 0,
            "inplace_update_support": 0,
            "enable_blob_direct_write": 0,
            "remote_compaction_worker_threads": 0,
            "ingest_external_file_atomic_replace_one_in": 0,
            "use_txn": 0,
            "use_optimistic_txn": 0,
            "test_multi_ops_txns": 0,
            "user_timestamp_size": 0,
            "persist_user_defined_timestamps": 1,
            "use_blob_db": 0,
            "acquire_snapshot_one_in": 100,
            "compact_range_one_in": 100,
            "prefix_size": -1,
            "prefixpercent": 0,
            "iterpercent": 10,
        }
        for overrides in ({}, {"merge_before_compaction_filter": 0}):
            params = self.build_params(db_crashtest.default_params, compatible)
            params.update(overrides)
            finalized = db_crashtest.finalize_and_sanitize(params)
            post = finalized["merge_before_compaction_filter"]
            self.assertEqual(
                compatible["acquire_snapshot_one_in"] if post else 0,
                finalized["acquire_snapshot_one_in"],
            )
            self.assertEqual(10 if post else 0, finalized["iterpercent"])
            command, _ = db_crashtest.gen_cmd(finalized, [])
            self.assertIn(f"--merge_before_compaction_filter={post}", command)
            if not post:
                self.assertEqual(0, finalized["merge_before_filter_remove_deleted"])
                self.assertEqual(0, finalized["merge_before_filter_change_one_in"])
        # Removing records can change what a snapshot reads, so the remove/skip
        # mode uses the same no-snapshot settings as the default-order filter.
        params = self.build_params(db_crashtest.default_params, compatible)
        params["merge_before_filter_remove_deleted"] = 1
        finalized = db_crashtest.finalize_and_sanitize(params)
        self.assertEqual(1, finalized["merge_before_compaction_filter"])
        self.assertEqual(1, finalized["merge_before_filter_remove_deleted"])
        self.assertEqual(0, finalized["acquire_snapshot_one_in"])
        self.assertEqual(0, finalized["compact_range_one_in"])
        self.assertEqual(0, finalized["iterpercent"])
        for name in (
            "enable_compaction_filter",
            "use_txn",
            "use_optimistic_txn",
            "test_multi_ops_txns",
            "user_timestamp_size",
            "use_blob_db",
            "test_batches_snapshots",
            "sync_fault_injection",
            "disable_wal",
        ):
            with self.subTest(name=name):
                params = self.build_params(db_crashtest.default_params, compatible)
                params[name] = 0 if name == "enable_compaction_filter" else 1
                finalized = db_crashtest.finalize_and_sanitize(params)
                self.assertEqual(0, finalized["merge_before_compaction_filter"])
        # cf_lifecycle_params pins use_merge=0, so merge-before-filter must not
        # turn merges back on.
        params = db_crashtest.gen_cmd_params(
            self.build_mode_args("blackbox", cf_lifecycle=True)
        )
        params.update(
            {"enable_compaction_filter": 1, "merge_before_compaction_filter": 1}
        )
        for _ in range(20):
            finalized = db_crashtest.finalize_and_sanitize(self.build_params(params))
            self.assertEqual(0, finalized["use_merge"])

    def test_user_timestamp_keeps_merge_random(self):
        db_crashtest = self.load_db_crashtest()
        base = dict(db_crashtest.default_params)
        base.update(db_crashtest.ts_params)
        # gen_cmd_params() adds this from the command line arguments.
        base["test_best_efforts_recovery"] = 0
        # Blob direct write turns merges off, so keep it off here.
        base["enable_blob_direct_write"] = 0
        # ts_params leaves use_merge random, so some runs with timestamps use
        # merges and some do not.
        seen = set()
        for seed in range(32):
            with self.subTest(seed=seed):
                db_crashtest.random.seed(seed)
                params = self.build_params(base)
                finalized = db_crashtest.finalize_and_sanitize(params)
                seen.add(finalized["use_merge"])
        self.assertEqual({0, 1}, seen)
        # An explicit use_merge=1 stays on.
        params = self.build_params(base, {"use_merge": 1})
        finalized = db_crashtest.finalize_and_sanitize(params)
        self.assertEqual(1, finalized["use_merge"])

    def test_stress_cmd_env_defaults_tsan_suppressions(self):
        os.environ.pop(_TSAN_OPTIONS_ENV_VAR, None)
        db_crashtest = self.load_db_crashtest()

        env = db_crashtest.stress_cmd_env()

        self.assertEqual(
            "suppressions="
            + os.path.abspath(
                os.path.join(os.path.dirname(__file__), "tsan_suppressions.txt")
            ),
            env[_TSAN_OPTIONS_ENV_VAR],
        )

    def test_stress_cmd_env_preserves_tsan_options(self):
        os.environ[_TSAN_OPTIONS_ENV_VAR] = "halt_on_error=1"
        db_crashtest = self.load_db_crashtest()

        env = db_crashtest.stress_cmd_env()

        self.assertEqual("halt_on_error=1", env[_TSAN_OPTIONS_ENV_VAR])

    def test_generated_command_uses_async_db_api(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {"use_async_db_api": 1},
        )

        command, _ = db_crashtest.gen_cmd(params, [])

        self.assertIn("--use_async_db_api=1", command)
        self.assertFalse(
            any(arg.startswith("--use_coro_db_api=") for arg in command)
        )

    def test_stress_diagnostics_directory_creation_failure_is_non_fatal(self):
        db_crashtest = self.load_db_crashtest()
        diagnostics_path = os.path.join(
            self.test_tmpdir, "rocksdb_crashtest_diagnostics"
        )
        with open(diagnostics_path, "w", encoding="utf-8"):
            pass
        params = {
            "stress_diagnostics_breadcrumbs": 1,
            "stress_diagnostics_dir": "",
        }
        output = io.StringIO()

        with redirect_stdout(output):
            db_crashtest.set_default_stress_diagnostics_dir(params)

        self.assertEqual("", params["stress_diagnostics_dir"])
        self.assertIsNone(db_crashtest.diagnostics_dir_global)
        self.assertIn(
            "Failed to create stress diagnostics directory", output.getvalue()
        )

    def test_stress_diagnostics_cleanup_failure_is_non_fatal(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.get_diagnostics_dir()
        output = io.StringIO()

        with mock.patch.object(
            db_crashtest.os,
            "rmdir",
            side_effect=OSError("injected cleanup failure"),
        ):
            with redirect_stdout(output):
                db_crashtest.cleanup_stress_diagnostics_dir()

        self.assertIsNone(db_crashtest.diagnostics_dir_global)
        self.assertIn(
            "Failed to clean up stress diagnostics directory", output.getvalue()
        )

    def test_stress_diagnostics_cleanup_preserves_unrelated_files(self):
        db_crashtest = self.load_db_crashtest()
        diagnostics_dir = db_crashtest.get_diagnostics_dir()
        unrelated_path = os.path.join(diagnostics_dir, "keep-me.txt")
        whitespace_path = os.path.join(
            diagnostics_dir, "keep me.pid_1.thread_0.breadcrumbs.txt"
        )
        unicode_path = os.path.join(
            diagnostics_dir, "keep_me_\N{SNOWMAN}.pid_1.thread_0.breadcrumbs.txt"
        )
        diagnostic_path = os.path.join(
            diagnostics_dir, "db.pid_1.thread_0.breadcrumbs.txt"
        )
        witness_path = os.path.join(
            diagnostics_dir,
            "db.pid_1.thread_0.prefix_scan_batched.witness.txt",
        )
        witness_temp_path = witness_path + ".tmp"
        for path in (unrelated_path, whitespace_path, unicode_path):
            with open(path, "w", encoding="utf-8"):
                pass
        for path in (diagnostic_path, witness_path, witness_temp_path):
            with open(path, "w", encoding="utf-8"):
                pass

        db_crashtest.cleanup_stress_diagnostics_dir()

        self.assertTrue(os.path.exists(unrelated_path))
        self.assertTrue(os.path.exists(whitespace_path))
        self.assertTrue(os.path.exists(unicode_path))
        self.assertFalse(os.path.exists(diagnostic_path))
        self.assertFalse(os.path.exists(witness_path))
        self.assertFalse(os.path.exists(witness_temp_path))
        self.assertIsNone(db_crashtest.diagnostics_dir_global)

    def test_stress_diagnostics_rejects_symlinked_auto_directory(self):
        db_crashtest = self.load_db_crashtest()
        diagnostics_path = os.path.join(
            self.test_tmpdir, "rocksdb_crashtest_diagnostics"
        )
        target_dir = os.path.join(self.test_tmpdir, "unrelated")
        os.mkdir(target_dir)
        target_file = os.path.join(
            target_dir, "db.pid_1.thread_0.breadcrumbs.txt"
        )
        with open(target_file, "w", encoding="utf-8"):
            pass
        os.symlink(target_dir, diagnostics_path)
        params = {
            "stress_diagnostics_breadcrumbs": 1,
            "stress_diagnostics_dir": "",
        }

        db_crashtest.set_default_stress_diagnostics_dir(params)
        db_crashtest.prune_stress_diagnostics_dir(current_pid=1)
        db_crashtest.cleanup_stress_diagnostics_dir()

        self.assertEqual("", params["stress_diagnostics_dir"])
        self.assertTrue(os.path.exists(target_file))
        self.assertIsNone(db_crashtest.diagnostics_dir_global)

    def test_stress_diagnostics_pruning_keeps_recent_processes(self):
        db_crashtest = self.load_db_crashtest()
        diagnostics_dir = db_crashtest.get_diagnostics_dir()
        self.register_diagnostics_dir_cleanup(db_crashtest)
        unrelated_path = os.path.join(diagnostics_dir, "keep-me.txt")
        misleading_path = os.path.join(diagnostics_dir, "notes.pid_1.txt")
        with open(unrelated_path, "w", encoding="utf-8"):
            pass
        with open(misleading_path, "w", encoding="utf-8"):
            pass

        for pid in range(10):
            path = os.path.join(
                diagnostics_dir, f"db.pid_{pid}.thread_0.breadcrumbs.txt"
            )
            with open(path, "w", encoding="utf-8"):
                pass
            os.utime(path, ns=(pid + 1, pid + 1))

        db_crashtest.prune_stress_diagnostics_dir(current_pid=9)

        self.assertTrue(os.path.exists(unrelated_path))
        self.assertTrue(os.path.exists(misleading_path))
        self.assertFalse(
            os.path.exists(
                os.path.join(
                    diagnostics_dir, "db.pid_0.thread_0.breadcrumbs.txt"
                )
            )
        )
        self.assertFalse(
            os.path.exists(
                os.path.join(
                    diagnostics_dir, "db.pid_1.thread_0.breadcrumbs.txt"
                )
            )
        )
        for pid in range(2, 10):
            self.assertTrue(
                os.path.exists(
                    os.path.join(
                        diagnostics_dir, f"db.pid_{pid}.thread_0.breadcrumbs.txt"
                    )
                )
            )

    def test_stress_diagnostics_pruning_ignores_explicit_directory(self):
        db_crashtest = self.load_db_crashtest()
        explicit_dir = os.path.join(self.test_tmpdir, "explicit_diagnostics")
        os.mkdir(explicit_dir)
        path = os.path.join(explicit_dir, "db.pid_1.thread_0.breadcrumbs.txt")
        with open(path, "w", encoding="utf-8"):
            pass

        db_crashtest.prune_stress_diagnostics_dir(current_pid=1)

        self.assertTrue(os.path.exists(path))

    def test_stress_diagnostics_defaults_to_local_artifact_dir(self):
        db_crashtest = self.load_db_crashtest()
        self.register_diagnostics_dir_cleanup(db_crashtest)
        params = db_crashtest.gen_cmd_params(self.build_mode_args("blackbox"))
        params["db"] = self.test_tmpdir

        db_crashtest.set_default_stress_diagnostics_dir(params)
        command, finalized = db_crashtest.gen_cmd(params, [])

        self.assertEqual(1, finalized["stress_diagnostics_breadcrumbs"])
        self.assertEqual(1, finalized["stress_diagnostics_scan_witness"])
        self.assertEqual(
            os.path.join(self.test_tmpdir, "rocksdb_crashtest_diagnostics"),
            finalized["stress_diagnostics_dir"],
        )
        self.assertTrue(os.path.isdir(finalized["stress_diagnostics_dir"]))
        self.assertIn("--stress_diagnostics_breadcrumbs=1", command)
        self.assertIn("--stress_diagnostics_scan_witness=1", command)
        self.assertIn(
            "--stress_diagnostics_dir=" + finalized["stress_diagnostics_dir"],
            command,
        )

    def test_cf_consistency_randomizes_secondary(self):
        db_crashtest = self.load_db_crashtest()

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args("blackbox", cf_consistency=True)
        )

        with mock.patch.object(db_crashtest.random, "randint", side_effect=[0, 1]):
            self.assertEqual(0, params["test_secondary"]())
            self.assertEqual(1, params["test_secondary"]())

    def test_cpu_corruption_verification_disables_atomic_replace(self):
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args("blackbox")

        params = db_crashtest.gen_cmd_params(
            args, ["--verify_cpu_corruption_dir=/tmp/cpu_corruption"]
        )
        self.assertEqual(0, params["atomic_replace_on_close"])

        # Without the argument, the mode stays random.
        params = db_crashtest.gen_cmd_params(args, [])
        with mock.patch.object(db_crashtest.random, "choice", return_value=1):
            self.assertEqual(1, params["atomic_replace_on_close"]())

        # An explicit request is kept, and db_stress reports the conflict.
        args = self.build_mode_args("blackbox", atomic_replace_on_close=1)
        params = db_crashtest.gen_cmd_params(
            args, ["--verify_cpu_corruption_dir=/tmp/cpu_corruption"]
        )
        self.assertNotEqual(0, params["atomic_replace_on_close"])

    def test_manifest_options_tracking_is_randomized_per_invocation(self):
        db_crashtest = self.load_db_crashtest()
        choose_tracking = db_crashtest.default_params[
            "track_options_file_number_in_manifest"
        ]

        with mock.patch.object(db_crashtest.random, "randint", side_effect=[0, 1]):
            self.assertEqual(0, choose_tracking())
            self.assertEqual(1, choose_tracking())

    def test_s3fifo_charge_ghost_metadata_is_randomized(self):
        db_crashtest = self.load_db_crashtest()
        choose = db_crashtest.default_params["s3fifo_charge_ghost_metadata"]

        with mock.patch.object(db_crashtest.random, "randint", side_effect=[0, 1]):
            self.assertEqual(0, choose())
            self.assertEqual(1, choose())

    def test_finalize_s3fifo_drops_secondary_cache_and_picks_auto_shards(self):
        db_crashtest = self.load_db_crashtest()
        uri = "compressed_secondary_cache://capacity=8388608"

        def finalize(overrides, coin):
            params = self.build_params(
                db_crashtest.default_params,
                {"cache_type": "s3fifo_cache", **overrides},
            )
            with mock.patch.object(
                db_crashtest.random,
                "randint",
                side_effect=lambda a, b: b if coin else a,
            ):
                return db_crashtest.finalize_and_sanitize(params)

        drawn_size = {
            "secondary_cache_uri": lambda: "",
            "compressed_secondary_cache_size": lambda: 16777216,
        }
        drawn_uri = {
            "secondary_cache_uri": lambda: uri,
            "compressed_secondary_cache_size": lambda: 16777216,
        }
        # Both coins up: no secondary cache, automatic shard count.
        for drawn in (drawn_size, drawn_uri):
            finalized = finalize(drawn, coin=True)
            self.assertEqual("", finalized["secondary_cache_uri"])
            self.assertEqual(0, finalized["compressed_secondary_cache_size"])
            self.assertEqual(0.0, finalized["compressed_secondary_cache_ratio"])
            self.assertEqual(-1, finalized["cache_numshardbits"])
        # Both coins down: the drawn secondary cache stays, shards untouched.
        finalized = finalize(drawn_size, coin=False)
        self.assertEqual(16777216, finalized["compressed_secondary_cache_size"])
        self.assertNotIn("cache_numshardbits", finalized)
        self.assertEqual(uri, finalize(drawn_uri, coin=False)["secondary_cache_uri"])
        # A secondary cache given explicitly is never dropped.
        explicit_size = {
            "secondary_cache_uri": "",
            "compressed_secondary_cache_size": 16777216,
        }
        finalized = finalize(explicit_size, coin=True)
        self.assertEqual(16777216, finalized["compressed_secondary_cache_size"])
        self.assertEqual(-1, finalized["cache_numshardbits"])
        finalized = finalize({"secondary_cache_uri": uri}, coin=True)
        self.assertEqual(uri, finalized["secondary_cache_uri"])

    def test_cf_lifecycle_profile_and_schedule(self):
        db_crashtest = self.load_db_crashtest()
        params = db_crashtest.gen_cmd_params(
            self.build_mode_args("blackbox", cf_lifecycle=True)
        )
        finalized_params = db_crashtest.finalize_and_sanitize(
            self.build_params(params)
        )

        self.assertEqual(1, params["test_cf_lifecycle"])
        self.assertEqual(2, params["column_families"])
        self.assertEqual(1, params["threads"])
        self.assertEqual(0, params["metadata_write_fault_one_in"])
        self.assertEqual(0, params["reuse_manifest_on_open"])
        self.assertEqual(100, params["writepercent"])
        self.assertEqual(0, params["readpercent"])
        self.assertEqual(1, params["skip_verifydb"])
        self.assertEqual(0, params["verify_db_one_in"])
        self.assertEqual(0, params["verify_iterator_with_expected_state_one_in"])
        self.assertEqual(0, params["set_options_one_in"])
        self.assertEqual(0, params["compact_range_one_in"])
        self.assertEqual(0, params["remote_compaction_worker_threads"])
        self.assertEqual(1, finalized_params["num_dbs"])
        self.assertEqual(100, finalized_params["clear_column_family_one_in"])
        self.assertGreaterEqual(
            finalized_params["max_key"]
            >> finalized_params["log2_keys_per_lock"],
            1,
        )
        self.assertLessEqual(
            finalized_params["max_key"]
            >> finalized_params["log2_keys_per_lock"],
            16,
        )
        self.assertEqual(
            {
                "cf_lifecycle_fault_target": 1,
                "track_options_file_number_in_manifest": 1,
                "clear_column_family_one_in": 1,
            },
            db_crashtest.cf_lifecycle_iteration_overrides(0),
        )
        self.assertEqual(0, db_crashtest.cf_lifecycle_iteration_overrides(1)[
            "track_options_file_number_in_manifest"
        ])
        self.assertEqual(
            2,
            db_crashtest.cf_lifecycle_iteration_overrides(2)[
                "cf_lifecycle_fault_target"
            ],
        )
        self.assertEqual(
            100,
            db_crashtest.cf_lifecycle_iteration_overrides(3)[
                "clear_column_family_one_in"
            ],
        )

        params.update(db_crashtest.cf_lifecycle_iteration_overrides(1))
        params.update(
            {
                "destroy_db_initially": 0,
                "max_key": 10000,
                "log2_keys_per_lock": 0,
            }
        )
        cmd, _ = db_crashtest.gen_cmd(
            self.build_params(params),
            [
                "-track_options_file_number_in_manifest=true",
                "--cf_lifecycle_fault_target=2",
                "--clear_column_family_one_in=1",
                "-destroy_db_initially=true",
                "--max_key=1000000",
                "-log2_keys_per_lock=0",
            ],
        )
        self.assertEqual(
            [
                "--cf_lifecycle_fault_target=0",
                "--track_options_file_number_in_manifest=0",
                "--clear_column_family_one_in=0",
                "--destroy_db_initially=0",
                "--max_key=10000",
                "--log2_keys_per_lock=10",
            ],
            cmd[-6:],
        )

        params["destroy_db_initially"] = 1
        first_cmd, _ = db_crashtest.gen_cmd(
            self.build_params(params), ["-destroy_db_initially=false"]
        )
        self.assertEqual("--destroy_db_initially=1", first_cmd[-3])

    def test_generated_command_disables_unmanaged_lifecycle_mode(self):
        db_crashtest = self.load_db_crashtest()
        params = db_crashtest.gen_cmd_params(self.build_mode_args("blackbox"))

        cmd, _ = db_crashtest.gen_cmd(
            self.build_params(params),
            ["--flagfile=flags.txt", "-test_cf_lifecycle=1", "--", "ignored"],
        )

        terminator_index = cmd.index("--")
        self.assertEqual(
            [
                "-test_cf_lifecycle=1",
                "--test_cf_lifecycle=0",
                "--destroy_db_and_exit=0",
            ],
            cmd[terminator_index - 3 : terminator_index],
        )

    def test_cf_lifecycle_rejects_direct_low_level_controls(self):
        for control in (
            "--test_cf_lifecycle=1",
            "--cf_lifecycle_fault_target=1",
        ):
            with self.subTest(control=control):
                db_crashtest = self.load_db_crashtest(["liveness", control])
                with mock.patch.object(sys, "stderr", io.StringIO()):
                    with self.assertRaisesRegex(SystemExit, "2"):
                        db_crashtest.main()

    def test_cf_lifecycle_rejects_argument_terminator(self):
        db_crashtest = self.load_db_crashtest(
            ["blackbox", "--cf_lifecycle", "-user_override=true", "--"]
        )

        with mock.patch.object(sys, "stderr", io.StringIO()):
            with self.assertRaisesRegex(SystemExit, "2"):
                db_crashtest.main()

    def test_expected_cf_lifecycle_fault_requires_exit_and_marker(self):
        db_crashtest = self.load_db_crashtest()
        params = {"cf_lifecycle_fault_target": 1}
        marker = "EXPECTED_CF_LIFECYCLE_FAULT target=options"

        self.assertTrue(
            db_crashtest.expected_cf_lifecycle_fault_observed(
                params, False, 86, marker
            )
        )
        self.assertFalse(
            db_crashtest.expected_cf_lifecycle_fault_observed(
                params, True, 86, marker
            )
        )
        self.assertFalse(
            db_crashtest.expected_cf_lifecycle_fault_observed(
                params, False, 1, marker
            )
        )
        self.assertFalse(
            db_crashtest.expected_cf_lifecycle_fault_observed(
                params, False, 86, ""
            )
        )
        self.assertFalse(
            db_crashtest.expected_cf_lifecycle_fault_observed(
                params, False, 86, marker + "_extra"
            )
        )

    def test_cf_lifecycle_success_count_requires_exact_lines(self):
        db_crashtest = self.load_db_crashtest()

        self.assertEqual(
            2,
            db_crashtest.count_cf_lifecycle_successes(
                "CF_LIFECYCLE_SUCCESS\n"
                "NOT_CF_LIFECYCLE_SUCCESS\n"
                "CF_LIFECYCLE_SUCCESS\n"
            ),
        )

    def test_cf_lifecycle_requires_repeated_successful_recreation(self):
        db_crashtest = self.load_db_crashtest()

        self.assertEqual(
            ["success"],
            db_crashtest.missing_cf_lifecycle_coverage(
                {"options": 1, "manifest": 1, "success": 1}
            ),
        )
        self.assertEqual(
            [],
            db_crashtest.missing_cf_lifecycle_coverage(
                {"options": 1, "manifest": 1, "success": 2}
            ),
        )

    def test_final_verification_failure_is_lifecycle_only(self):
        db_crashtest = self.load_db_crashtest()
        ordinary_args = self.build_mode_args("blackbox")
        lifecycle_args = self.build_mode_args("blackbox", cf_lifecycle=True)

        self.assertFalse(
            db_crashtest.cf_lifecycle_final_verification_failed(
                ordinary_args, True, -15
            )
        )
        self.assertTrue(
            db_crashtest.cf_lifecycle_final_verification_failed(
                lifecycle_args, True, -15
            )
        )
        self.assertTrue(
            db_crashtest.cf_lifecycle_final_verification_failed(
                lifecycle_args, False, 1
            )
        )
        self.assertFalse(
            db_crashtest.cf_lifecycle_final_verification_failed(
                lifecycle_args, False, 0
            )
        )

    def test_skip_verifydb_disables_verification_knobs(self):
        db_crashtest = self.load_db_crashtest()

        unfinalized = db_crashtest.gen_cmd_params(
            self.build_mode_args(
                "blackbox",
                cf_consistency=True,
                test_best_efforts_recovery=True,
            )
        )
        unfinalized["db"] = self.test_tmpdir
        params = db_crashtest.finalize_and_sanitize(unfinalized)

        # `db_stress` rejects either knob when `skip_verifydb` is set.
        self.assertEqual(1, params["skip_verifydb"])
        self.assertEqual(0, params["continuous_verification_interval"])
        self.assertEqual(0, params["verify_db_one_in"])

    def test_stress_diagnostics_disabled_does_not_allocate_dir(self):
        db_crashtest = self.load_db_crashtest()
        params = {
            "stress_diagnostics_breadcrumbs": 0,
            "stress_diagnostics_scan_witness": 0,
            "stress_diagnostics_dir": "",
        }

        db_crashtest.set_default_stress_diagnostics_dir(params)

        self.assertEqual("", params["stress_diagnostics_dir"])
        self.assertIsNone(db_crashtest.diagnostics_dir_global)

    def test_stress_diagnostics_scan_witness_uses_independent_gate(self):
        db_crashtest = self.load_db_crashtest()
        self.register_diagnostics_dir_cleanup(db_crashtest)
        params = {
            "stress_diagnostics_breadcrumbs": 0,
            "stress_diagnostics_scan_witness": 1,
            "stress_diagnostics_dir": "",
        }

        db_crashtest.set_default_stress_diagnostics_dir(params)

        self.assertEqual(
            os.path.join(self.test_tmpdir, "rocksdb_crashtest_diagnostics"),
            params["stress_diagnostics_dir"],
        )

    def test_stress_diagnostics_paths_include_artifact_dir(self):
        db_crashtest = self.load_db_crashtest()
        diagnostics_dir = os.path.join(self.test_tmpdir, "diagnostics")

        self.assertEqual(
            ["/db", "/expected", diagnostics_dir],
            db_crashtest.diagnostic_paths(
                {
                    "db": "/db",
                    "expected_values_dir": "/expected",
                    "stress_diagnostics_dir": diagnostics_dir,
                }
            ),
        )

    def test_full_external_table_profile(self):
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args(
            test_type="blackbox", test_full_external_table=True
        )
        # In-place updates would disable the snapshots asserted below.
        db_crashtest.default_params["inplace_update_support"] = 0

        # Choose the blob overlay whenever it is consulted. The full external
        # table profile must bypass that random overlay.
        with mock.patch.object(
            db_crashtest.random, "choice", side_effect=lambda values: values[-1]
        ):
            params = db_crashtest.gen_cmd_params(args)
        command_params = dict(params)
        command_params["enable_compaction_filter"] = 0
        command_params["db"] = self.test_tmpdir
        command, finalized = db_crashtest.gen_cmd(command_params, [])

        expected = {
            "backup_one_in": 0,
            "column_families": 1,
            "open_files": 100,
            "target_file_size_base": 1024 * 1024,
            "target_file_size_multiplier": 1,
            "write_buffer_size": 1024 * 1024,
            "delpercent": 4,
            "delrangepercent": 1,
            "get_property_one_in": 0,
            "get_properties_of_all_tables_one_in": 0,
            "ingest_external_file_with_embedded_blobs": 0,
            "ingest_wbwi_one_in": 0,
            "preclude_last_level_data_seconds": 0,
            "preserve_internal_time_seconds": 0,
            "remote_compaction_worker_threads": 0,
            "set_options_one_in": 0,
            "use_full_external_table": 1,
            "use_timed_put_one_in": 0,
            "user_timestamp_size": 0,
        }
        self.assertEqual(expected, db_crashtest.full_external_table_params)
        for key, value in expected.items():
            if key not in ("delpercent", "delrangepercent"):
                self.assertEqual(value, finalized.get(key))
        self.assertEqual(
            5, finalized["delpercent"] + finalized["delrangepercent"]
        )
        self.assertIn(finalized["delrangepercent"], (0, 1))
        for inherited_param in (
            "adaptive_readahead",
            "allow_unprepared_value",
            "async_io",
            "block_protection_bytes_per_key",
            "bottommost_compression_type",
            "check_multiget_consistency",
            "checksum_type",
            "compression_auto_skip",
            "compression_manager",
            "compression_type",
            "enable_checksum_handoff",
            "enable_compaction_filter",
            "file_checksum_impl",
            "ingest_external_file_one_in",
            "inplace_update_support",
            "mmap_read",
            "min_tombstones_for_range_conversion",
            "paranoid_file_checks",
            "test_batches_snapshots",
            "use_async_db_api",
            "use_merge",
            "use_multiget",
            "use_multiscan",
            "use_trie_index",
            "verify_checksum_one_in",
            "verify_file_checksums_one_in",
            "verify_manifest_content_on_close",
        ):
            self.assertIs(
                db_crashtest.default_params[inherited_param],
                params[inherited_param],
            )
        self.assertEqual(10 * 1024 * 1024, finalized["max_bytes_for_level_base"])
        self.assertEqual(1, finalized["verify_sst_unique_id_in_manifest"])
        self.assertGreater(finalized["acquire_snapshot_one_in"], 0)
        self.assertNotIn("test_backward_scan", finalized)
        self.assertIn("--use_full_external_table=1", command)
        self.assertFalse(
            any(arg.startswith("--test_full_external_table=") for arg in command)
        )
        for fault_param in (
            "metadata_read_fault_one_in",
            "metadata_write_fault_one_in",
            "open_metadata_read_fault_one_in",
            "open_metadata_write_fault_one_in",
            "open_read_fault_one_in",
            "open_write_fault_one_in",
            "read_fault_one_in",
            "sync_fault_injection",
            "write_fault_one_in",
        ):
            self.assertIs(db_crashtest.default_params[fault_param], params[fault_param])

    def test_cache_and_write_buffer_size_multiplier_preserves_randomization(self):
        db_crashtest = self.load_db_crashtest()
        cache_sizes = iter([8 * 1024 * 1024, 32 * 1024 * 1024])
        params = self.build_params(
            db_crashtest.default_params,
            {
                "cache_size": lambda: next(cache_sizes),
                # Keep the block/readahead/cache override off (see
                # finalize_and_sanitize) so it does not replace cache_size.
                "prefix_size": -1,
                "test_batches_snapshots": 0,
                "write_buffer_size": 32 * 1024 * 1024,
                "cache_and_write_buffer_size_multiplier": 0.5,
            },
        )

        first_command, _ = db_crashtest.gen_cmd(params, [])
        second_command, _ = db_crashtest.gen_cmd(params, [])

        self.assertIn("--cache_size=4194304", first_command)
        self.assertIn("--cache_size=16777216", second_command)
        self.assertIn("--write_buffer_size=16777216", first_command)
        self.assertIn("--write_buffer_size=16777216", second_command)
        self.assertFalse(
            any(
                arg.startswith("--cache_and_write_buffer_size_multiplier=")
                for arg in first_command
            )
        )

    def test_wbm_flush_policy_coverage(self):
        db_crashtest = self.load_db_crashtest()
        for policy in db_crashtest._WBM_FLUSH_POLICIES:
            params = db_crashtest.gen_cmd_params(
                self.build_mode_args(
                    cache_size=8 * 1024 * 1024,
                    db=self.test_tmpdir,
                    db_write_buffer_size=1024 * 1024,
                    num_dbs=1,
                    use_write_buffer_manager=1,
                    wbm_flush_policy=policy,
                )
            )

            command, _ = db_crashtest.gen_cmd(params, [])

            self.assertIn(f"--wbm_flush_policy={policy}", command)
            expected_num_dbs = (
                2
                if policy == db_crashtest._WBM_FLUSH_LARGEST_ACROSS_DBS
                else 1
            )
            self.assertIn(f"--num_dbs={expected_num_dbs}", command)

    def test_cross_db_wbm_policy_keeps_db_topology_stable(self):
        db_crashtest = self.load_db_crashtest()
        policies = iter([db_crashtest._WBM_FLUSH_LARGEST_ACROSS_DBS, 0])
        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(
                cache_size=8 * 1024 * 1024,
                db=self.test_tmpdir,
                db_write_buffer_size=1024 * 1024,
                num_dbs=1,
                use_write_buffer_manager=1,
                wbm_flush_policy=lambda: next(policies),
            )
        )

        first_command, _ = db_crashtest.gen_cmd(params, [])
        second_command, _ = db_crashtest.gen_cmd(params, [])

        self.assertEqual(
            db_crashtest._WBM_FLUSH_LARGEST_ACROSS_DBS,
            params["wbm_flush_policy"],
        )
        self.assertEqual(2, params["num_dbs"])
        for command in (first_command, second_command):
            self.assertIn("--wbm_flush_policy=2", command)
            self.assertIn("--num_dbs=2", command)

    def test_cross_db_wbm_policy_does_not_force_two_dbs_when_disabled(self):
        db_crashtest = self.load_db_crashtest()
        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(
                db=self.test_tmpdir,
                num_dbs=1,
                use_write_buffer_manager=0,
                wbm_flush_policy=db_crashtest._WBM_FLUSH_LARGEST_ACROSS_DBS,
            )
        )

        command, _ = db_crashtest.gen_cmd(params, [])

        self.assertEqual(1, params["num_dbs"])
        self.assertIn("--wbm_flush_policy=0", command)
        self.assertIn("--num_dbs=1", command)

    def test_cache_and_write_buffer_size_multiplier_respects_write_buffer_minimum(
        self,
    ):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "write_buffer_size": 64 * 1024,
                "cache_and_write_buffer_size_multiplier": 0.5,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(64 * 1024, finalized["write_buffer_size"])
        self.assertNotIn("cache_and_write_buffer_size_multiplier", finalized)

    def test_get_ev_parent_dir_preserves_existing_contents(self):
        os.makedirs(self.expected_dir)
        marker = os.path.join(self.expected_dir, "marker")
        with open(marker, "w") as f:
            f.write("keep")

        db_crashtest = self.load_db_crashtest()

        expected_dir = db_crashtest.get_ev_parent_dir()

        self.assertEqual(self.expected_dir, expected_dir)
        self.assertTrue(os.path.exists(marker))

    def test_finalize_keeps_parallel_compression_with_trie_index(self):
        db_crashtest = self.load_db_crashtest()
        for index_mode in range(5):
            with self.subTest(index_mode=index_mode):
                params = self.build_params(
                    db_crashtest.default_params,
                    {
                        "use_trie_index": 1,
                        "index_mode": index_mode,
                        "compression_parallel_threads": 4,
                    },
                )

                finalized = db_crashtest.finalize_and_sanitize(params)

                self.assertEqual(1, finalized["use_trie_index"])
                self.assertEqual(4, finalized["compression_parallel_threads"])

    def test_finalize_disables_test_batches_snapshots_when_disable_wal(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "disable_wal": 1,
                "test_batches_snapshots": 1,
                # finalize_and_sanitize() intentionally forces disable_wal=0
                # when inplace_update_support=1.
                "inplace_update_support": 0,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(1, finalized["disable_wal"])
        self.assertEqual(0, finalized["test_batches_snapshots"])

    def test_finalize_disables_test_batches_snapshots_for_blob_direct_write(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            dict(
                list(db_crashtest.default_params.items())
                + list(db_crashtest.blob_direct_write_multi_get_entity_params.items())
            ),
            {
                "test_batches_snapshots": 1,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(1, finalized["enable_blob_direct_write"])
        self.assertEqual(1, finalized["disable_wal"])
        self.assertEqual(0, finalized["test_batches_snapshots"])

    def test_atomic_flush_is_random_with_wal_enabled(self):
        db_crashtest = self.load_db_crashtest()
        for name, profile in (
            ("default", {}),
            ("cf_consistency", db_crashtest.cf_consistency_params),
        ):
            base = dict(db_crashtest.default_params)
            base.update(profile)
            # finalize_and_sanitize() forces disable_wal=0 with
            # inplace_update_support=1, which is drawn once at import time.
            base["inplace_update_support"] = 0
            seen_with_wal = set()
            for seed in range(64):
                with self.subTest(profile=name, seed=seed):
                    db_crashtest.random.seed(seed)
                    finalized = db_crashtest.finalize_and_sanitize(
                        self.build_params(base, {"disable_wal": 0})
                    )
                    if finalized["disable_wal"] == 0:
                        seen_with_wal.add(finalized["atomic_flush"])
                    if finalized["atomic_flush"] == 1:
                        self.assertEqual(0, finalized["enable_pipelined_write"])

                    db_crashtest.random.seed(seed)
                    finalized = db_crashtest.finalize_and_sanitize(
                        self.build_params(base, {"disable_wal": 1})
                    )
                    self.assertEqual(1, finalized["disable_wal"])
                    self.assertEqual(1, finalized["atomic_flush"])
            self.assertEqual({0, 1}, seen_with_wal, name)

    def test_finalize_disables_atomic_flush_for_memtable_only_timestamps(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "atomic_flush": 1,
                "disable_wal": 0,
                "inplace_update_support": 0,
                "persist_user_defined_timestamps": 0,
                # gen_cmd_params() adds this from the command line arguments.
                "test_best_efforts_recovery": 0,
                "user_timestamp_size": 8,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(0, finalized["atomic_flush"])
        self.assertEqual(0, finalized["disable_wal"])

    def test_finalize_file_scoped_wal_fault_profile(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "file_scope_wal_write_faults": 1,
                "inplace_update_support": 0,
                "write_fault_one_in": 0,
                "max_write_buffer_number": 3,
                "disable_wal": 1,
                "manual_wal_flush_one_in": 10,
                "use_txn": 1,
                "two_write_queues": 1,
                "enable_pipelined_write": 1,
                "unordered_write": 1,
                "recycle_log_file_num": 1,
                "WAL_ttl_seconds": 60,
                "WAL_size_limit_MB": 1,
                "track_and_verify_wals": 1,
                "enable_blob_direct_write": 1,
                "test_batches_snapshots": 1,
                "reopen": 10,
                "exclude_wal_from_write_fault_injection": 1,
                "inject_error_severity": 2,
                "sync_fault_injection": 1,
                "metadata_read_fault_one_in": 10,
                "metadata_write_fault_one_in": 10,
                "read_fault_one_in": 10,
                "open_metadata_read_fault_one_in": 10,
                "open_metadata_write_fault_one_in": 10,
                "open_read_fault_one_in": 10,
                "open_write_fault_one_in": 10,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(1, finalized["file_scope_wal_write_faults"])
        self.assertEqual(128, finalized["write_fault_one_in"])
        self.assertEqual(10, finalized["max_write_buffer_number"])
        self.assertEqual(0, finalized["test_batches_snapshots"])
        self.assertEqual(1, finalized["inject_error_severity"])
        for flag in [
            "disable_wal",
            "manual_wal_flush_one_in",
            "use_txn",
            "use_optimistic_txn",
            "test_multi_ops_txns",
            "two_write_queues",
            "enable_pipelined_write",
            "unordered_write",
            "recycle_log_file_num",
            "WAL_ttl_seconds",
            "WAL_size_limit_MB",
            "track_and_verify_wals",
            "enable_blob_direct_write",
            "reopen",
            "exclude_wal_from_write_fault_injection",
            "sync_fault_injection",
            "metadata_read_fault_one_in",
            "metadata_write_fault_one_in",
            "read_fault_one_in",
            "secondary_cache_fault_one_in",
            "open_metadata_read_fault_one_in",
            "open_metadata_write_fault_one_in",
            "open_read_fault_one_in",
            "open_write_fault_one_in",
        ]:
            self.assertEqual(0, finalized[flag], flag)

    def test_finalize_disables_ingest_wbwi_for_file_scoped_wal_faults(self):
        db_crashtest = self.load_db_crashtest()
        # Isolate the regression: the generic ingest_wbwi_one_in guard only
        # fires on disable_wal==0 / pipelined / unordered / timestamps, none of
        # which hold here. disable_wal starts at 1, so that guard leaves
        # ingest_wbwi_one_in untouched; the file-scoped WAL fault profile then
        # forces disable_wal=0 later, and must also disable the (now
        # unsupported) IngestWriteBatchWithIndex path.
        params = self.build_params(
            db_crashtest.default_params,
            {
                "file_scope_wal_write_faults": 1,
                "inplace_update_support": 0,
                "disable_wal": 1,
                "ingest_wbwi_one_in": 100,
                "enable_pipelined_write": 0,
                "unordered_write": 0,
                "user_timestamp_size": 0,
                "use_txn": 0,
                "two_write_queues": 0,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(0, finalized["disable_wal"])
        self.assertEqual(0, finalized["ingest_wbwi_one_in"])

    def test_auto_file_scoped_wal_faults_preserve_explicit_opt_outs(self):
        db_crashtest = self.load_db_crashtest()

        def choose_without_blob_profile(values):
            if values == [0] * 9 + [1]:
                return 0
            if values == [0] * 19 + [1]:
                return 1
            return values[0]

        for explicit_opt_out in [
            {"file_scope_wal_write_faults": 0},
            {"write_fault_one_in": 0},
            {"exclude_wal_from_write_fault_injection": 1},
            {"enable_blob_direct_write": 1},
            {"atomic_replace_on_close": 1},
        ]:
            with self.subTest(explicit_opt_out=explicit_opt_out):
                args = self.build_mode_args(
                    test_type="blackbox", **explicit_opt_out
                )
                with mock.patch.object(
                    db_crashtest.random,
                    "choice",
                    side_effect=choose_without_blob_profile,
                ):
                    params = db_crashtest.gen_cmd_params(args)

                self.assertEqual(0, params["file_scope_wal_write_faults"])

    def test_auto_file_scoped_wal_faults_skip_batch_mode(self):
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args(test_type="blackbox")
        db_crashtest.default_params["test_batches_snapshots"] = 1

        def choose_without_blob_profile(values):
            if values == [0] * 9 + [1]:
                return 0
            if values == [0] * 19 + [1]:
                return 1
            return values[0]

        with mock.patch.object(
            db_crashtest.random,
            "choice",
            side_effect=choose_without_blob_profile,
        ):
            params = db_crashtest.gen_cmd_params(args)

        self.assertEqual(0, params["file_scope_wal_write_faults"])

    def test_auto_file_scoped_wal_faults_skip_unsupported_inputs(self):
        db_crashtest = self.load_db_crashtest()

        def choose_without_blob_profile(values):
            if values == [0] * 9 + [1]:
                return 0
            if values == [0] * 19 + [1]:
                return 1
            return values[0]

        cases = [
            ({"best_efforts_recovery": 1}, []),
            ({"test_cf_consistency": 1}, []),
            ({}, ["--options_file=/tmp/OPTIONS"]),
            ({}, ["-options_file", "/tmp/OPTIONS"]),
            ({}, ["-disable_wal=1"]),
            ({}, ["-test_cf_consistency=1"]),
        ]
        for overrides, unknown_params in cases:
            with self.subTest(overrides=overrides, unknown_params=unknown_params):
                args = self.build_mode_args(test_type="blackbox", **overrides)
                with mock.patch.object(
                    db_crashtest.random,
                    "choice",
                    side_effect=choose_without_blob_profile,
                ):
                    params = db_crashtest.gen_cmd_params(args, unknown_params)

                self.assertEqual(0, params["file_scope_wal_write_faults"])

    def test_auto_file_scoped_wal_faults_select_eligible_profile(self):
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args(test_type="blackbox")
        db_crashtest.default_params["test_batches_snapshots"] = 0

        def choose_without_blob_profile(values):
            if values == [0] * 9 + [1]:
                return 0
            if values == [0] * 19 + [1]:
                return 1
            return values[0]

        with mock.patch.object(
            db_crashtest.random,
            "choice",
            side_effect=choose_without_blob_profile,
        ):
            params = db_crashtest.gen_cmd_params(args)

        self.assertEqual(1, params["file_scope_wal_write_faults"])

    def choose_without_blob_or_file_scope_profile(self, values):
        return values[0]

    def gen_inplace_update_cmd_params(self, db_crashtest, args, unknown_params=None):
        with mock.patch.object(
            db_crashtest.random,
            "choice",
            side_effect=self.choose_without_blob_or_file_scope_profile,
        ):
            params = db_crashtest.gen_cmd_params(args, unknown_params)
        params["db"] = self.test_tmpdir
        return params

    def assert_inplace_update_incompatible_features_off(self, finalized):
        self.assertEqual(1, finalized["inplace_update_support"])
        for flag in [
            "prefixpercent",
            "iterpercent",
            "acquire_snapshot_one_in",
            "compact_range_one_in",
            "check_multiget_consistency",
            "check_multiget_entity_consistency",
            "memtable_verify_per_key_checksum_on_seek",
            "test_batches_snapshots",
            "allow_concurrent_memtable_write",
            "remote_compaction_worker_threads",
            "lazy_entity_read_one_in",
            "sync_fault_injection",
            "disable_wal",
            "manual_wal_flush_one_in",
        ]:
            self.assertEqual(0, finalized[flag], flag)

    def test_inplace_update_support_stays_on_across_runs(self):
        for test_type, simple in (
            ("blackbox", False),
            ("blackbox", True),
            ("whitebox", False),
        ):
            with self.subTest(test_type=test_type, simple=simple):
                db_crashtest = self.load_db_crashtest()
                db_crashtest.default_params["inplace_update_support"] = 1
                args = self.build_mode_args(test_type=test_type, simple=simple)
                params = self.gen_inplace_update_cmd_params(db_crashtest, args)
                self.assertEqual(1, params["inplace_update_support"])
                # Features drawn per run must be turned off in every run, even
                # when a run draws them on.
                params.update(
                    {
                        "remote_compaction_worker_threads": 8,
                        "allow_concurrent_memtable_write": 1,
                        "test_batches_snapshots": 1,
                        "disable_wal": 1,
                        "sync_fault_injection": 1,
                        "memtable_verify_per_key_checksum_on_seek": 1,
                        "lazy_entity_read_one_in": 10,
                    }
                )
                for _ in range(20):
                    _, finalized = db_crashtest.gen_cmd(dict(params), [])
                    self.assert_inplace_update_incompatible_features_off(finalized)

    def test_explicit_incompatible_flag_disables_inplace_update_support(self):
        cases = [
            {"allow_concurrent_memtable_write": 1},
            {"test_batches_snapshots": 1},
            {"disable_wal": 1},
            {"remote_compaction_worker_threads": 8},
            {"lazy_entity_read_one_in": 10},
            {"memtablerep": "vector"},
            {"memtablerep": "sorted_hash"},
            {"inplace_update_support": 1, "memtablerep": "sorted_hash"},
            {"use_txn": 1},
            {"file_scope_wal_write_faults": 1},
            {"inplace_update_support": 1, "txn": True},
            {"test_best_efforts_recovery": True},
        ]
        for overrides in cases:
            with self.subTest(overrides=overrides):
                db_crashtest = self.load_db_crashtest()
                db_crashtest.default_params["inplace_update_support"] = 1
                args = self.build_mode_args(test_type="blackbox", **overrides)
                params = self.gen_inplace_update_cmd_params(db_crashtest, args)
                self.assertEqual(0, params["inplace_update_support"])
                _, finalized = db_crashtest.gen_cmd(dict(params), [])
                self.assertEqual(0, finalized["inplace_update_support"])

    def test_explicit_compatible_flag_keeps_inplace_update_support(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.default_params["inplace_update_support"] = 1
        args = self.build_mode_args(
            test_type="blackbox", delrangepercent=1, disable_wal=0
        )
        params = self.gen_inplace_update_cmd_params(db_crashtest, args)
        self.assertEqual(1, params["inplace_update_support"])
        # Multiscan turns range deletions off on its own.
        params["use_multiscan"] = 0
        _, finalized = db_crashtest.gen_cmd(dict(params), [])
        self.assertEqual(1, finalized["inplace_update_support"])
        self.assertEqual(1, finalized["delrangepercent"])

    def test_unparsed_args_disable_only_random_inplace_update_support(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.default_params["inplace_update_support"] = 1
        args = self.build_mode_args(test_type="blackbox")
        params = self.gen_inplace_update_cmd_params(
            db_crashtest, args, ["--options_file=/tmp/OPTIONS"]
        )
        self.assertEqual(0, params["inplace_update_support"])

        args = self.build_mode_args(test_type="blackbox", inplace_update_support=1)
        params = self.gen_inplace_update_cmd_params(
            db_crashtest, args, ["--options_file=/tmp/OPTIONS"]
        )
        self.assertEqual(1, params["inplace_update_support"])

    def test_profiles_skip_incompatible_blob_direct_write(self):
        def choose_last_blob_profile(values):
            if values == [0] * 9 + [1]:
                return 1
            return values[-1] if isinstance(values[0], dict) else values[0]

        cases = (
            ({}, "enable_blob_direct_write", 1),
            ({"inplace_update_support": 1}, "inplace_update_support", 1),
            ({"txn": True}, "use_txn", 1),
            ({"optimistic_txn": True}, "use_optimistic_txn", 1),
            ({"test_multiops_txn": True}, "test_multi_ops_txns", 1),
            ({"enable_ts": True}, "user_timestamp_size", 8),
        )
        for overrides, preserved_flag, expected_value in cases:
            with self.subTest(overrides=overrides):
                db_crashtest = self.load_db_crashtest()
                args = self.build_mode_args(test_type="blackbox", **overrides)
                with mock.patch.object(
                    db_crashtest.random, "choice", side_effect=choose_last_blob_profile
                ):
                    params = db_crashtest.gen_cmd_params(args)
                expected_direct_write = int(not overrides)
                self.assertEqual(
                    expected_direct_write, params.get("enable_blob_direct_write", 0)
                )
                self.assertEqual(expected_value, params[preserved_flag])
                if overrides:
                    self.assertEqual(
                        db_crashtest.blob_params["enable_blob_files"],
                        params["enable_blob_files"],
                    )
                _, finalized = db_crashtest.gen_cmd(self.build_params(params), [])
                self.assertEqual(expected_value, finalized[preserved_flag])

    def test_blob_indirection_flags_keep_db_stress_operation_mix_valid(self):
        # Generates the db_stress command of each crash_test.mk flavor that
        # --test_blob_indirection and --test_blob_indirection_toggle accept,
        # and checks that the blob indirection profile is in effect after
        # finalize_and_sanitize(), and that the command passes the operation
        # mix rule that db_stress checks at startup: the seven percentages add
        # up to 100 (db_stress_tool.cc). main() rejects the other flavors
        # (test_blob_indirection_flags_reject_incompatible_flavors).
        percent_flags = (
            "readpercent",
            "prefixpercent",
            "writepercent",
            "delpercent",
            "delrangepercent",
            "iterpercent",
            "customopspercent",
        )
        flavors = (
            {},
            {"txn": True},
            {"optimistic_txn": True},
            {"enable_ts": True},
            {"simple": True},
            {"simple": True, "txn": True},
            {"cf_consistency": True},
        )
        # Several seeds, because flavor options that would turn blob files off
        # (commit_bypass_memtable_one_in for txn, persist_user_defined_timestamps
        # for timestamps) are drawn at random.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            for test_type in ("blackbox", "whitebox"):
                for flavor, seed in (
                    (flavor, seed) for flavor in flavors for seed in range(20)
                ):
                    with self.subTest(
                        flag=flag, test_type=test_type, flavor=flavor, seed=seed
                    ):
                        db_crashtest = self.load_db_crashtest()
                        db_crashtest.random.seed(seed)
                        args = self.build_mode_args(
                            test_type=test_type, **dict(flavor, **{flag: True})
                        )
                        params = db_crashtest.gen_cmd_params(args)
                        _, finalized = db_crashtest.gen_cmd(
                            self.build_params(params), []
                        )

                        def value(key):
                            v = finalized.get(key, 0)
                            return int(v() if callable(v) else v)

                        self.assertEqual(100, sum(value(k) for k in percent_flags))
                        # The profile is in effect after finalize_and_sanitize():
                        # its write-heavy mix, blob files and its option flag,
                        # and no secondary instance (BlobDB does not support
                        # one).
                        self.assertEqual(55, value("writepercent"))
                        option_flag = (
                            "enable_blob_indirection"
                            if flag == "test_blob_indirection"
                            else "allow_setting_blob_indirection_dynamically"
                        )
                        self.assertEqual(1, value("enable_blob_files"))
                        self.assertEqual(1, value(option_flag))
                        self.assertEqual(0, value("test_secondary"))
                        # No offpeak window and no small periodic compaction
                        # time, which together can make compaction loop.
                        self.assertEqual("", finalized["daily_offpeak_time_utc"])
                        self.assertIn(value("periodic_compaction_seconds"), (0, 1800))
                        self.assertIn(value("compaction_ttl"), (0, 1800))
                        self.assertEqual(0, value("test_batches_snapshots"))
                        # No read fault rate of 1 in 32, which stops
                        # compactions of the profiles' many small files, and
                        # no metadata read fault rate of 1 in 32 (see
                        # gen_cmd_params()).
                        self.assertIn(value("read_fault_one_in"), (0, 1000))
                        self.assertIn(
                            value("metadata_read_fault_one_in"), (0, 1000)
                        )
                        # Statistics on, so that the end-of-run GC line
                        # prints, and every file open, so that blob file
                        # readers stay in the table cache.
                        self.assertEqual(1, value("statistics"))
                        self.assertEqual(-1, value("open_files"))

    def test_random_blob_override_leaves_out_blob_indirection_profiles(self):
        # Without --test_blob_indirection or --test_blob_indirection_toggle,
        # the 10% blob override never picks a blob indirection profile, in any
        # flavor. pick_blob_override() replaces random.choice(): for the
        # 1-in-10 choice ([0] * 9 + [1]) it returns 1, so the override always
        # happens; it records every list of profiles (dicts) it is given. The
        # flavors are the ones that get the blob override.
        flavors = (
            {},
            {"txn": True},
            {"optimistic_txn": True},
            {"enable_ts": True},
            {"test_multiops_txn": True, "txn": True},
        )
        for flavor in flavors:
            with self.subTest(flavor=flavor):
                db_crashtest = self.load_db_crashtest()
                profile_lists = []

                def pick_blob_override(values):
                    if values == [0] * 9 + [1]:
                        return 1
                    if isinstance(values[0], dict):
                        profile_lists.append(values)
                    return values[0]

                args = self.build_mode_args(test_type="blackbox", **flavor)
                with mock.patch.object(
                    db_crashtest.random, "choice", side_effect=pick_blob_override
                ):
                    db_crashtest.gen_cmd_params(args)
                self.assertTrue(profile_lists)
                for profiles in profile_lists:
                    for profile in profiles:
                        self.assertIsNot(profile, db_crashtest.blob_indirection_params)
                        self.assertIsNot(
                            profile, db_crashtest.blob_indirection_toggle_params
                        )

    def run_whitebox_commands(self, db_crashtest, args, count, after_command=None):
        # Runs whitebox_crash_main() with a fake execute_cmd() that records
        # each db_stress command and stops the loop after `count` commands.
        # `after_command(index)` runs after each recorded command. Returns the
        # commands.
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)
        commands = []

        class StopLoop(Exception):
            pass

        def fake_execute_cmd(
            cmd, timeout=None, timeout_pstack=False, expected_to_timeout=True
        ):
            commands.append(cmd)
            if len(commands) == count:
                raise StopLoop()
            if after_command is not None:
                after_command(len(commands) - 1)
            return (False, 0, "", "", 123)

        db_crashtest.execute_cmd = fake_execute_cmd
        db_crashtest.print_fault_injection_log = lambda pid: None
        # The whitebox loop waits 1 s between commands; skip that wait.
        with redirect_stdout(io.StringIO()), mock.patch.object(
            db_crashtest.time, "sleep", lambda seconds: None
        ):
            with self.assertRaises(StopLoop):
                db_crashtest.whitebox_crash_main(args, [])
        return commands

    def flag_value(self, cmd, name):
        values = [arg.split("=", 1)[1] for arg in cmd if arg.startswith(f"--{name}=")]
        self.assertEqual(1, len(values))
        return values[0]

    def test_blob_indirection_kill_mode_3_uses_a_tenth_of_ops_per_thread(self):
        # Kill mode 3 keeps only the GC and route retirement kill points, so an
        # iteration without GC is never killed. It must end on its own within
        # the run's time, so it uses a tenth of ops_per_thread. The fourth
        # command is kill mode 3. Kill modes 0-2 are checked in
        # test_blob_indirection_kill_modes_use_smaller_ops_per_thread.
        db_crashtest = self.load_db_crashtest()
        # The command line sets an offpeak window, a small periodic compaction
        # time and a small TTL, so that mode 3's overrides show in its command
        # (with a flag alone, the offpeak window is already empty and the
        # other two can already be 0).
        args = self.build_mode_args(
            test_type="whitebox",
            test_blob_indirection=True,
            duration=3600,
            daily_offpeak_time_utc="00:00-23:59",
            periodic_compaction_seconds=1,
            compaction_ttl=2,
        )
        commands = self.run_whitebox_commands(db_crashtest, args, count=4)
        ops = db_crashtest.whitebox_default_params["ops_per_thread"]
        self.assertIn(
            "SyncManifest", self.flag_value(commands[3], "kill_exclude_prefixes")
        )
        # Mode 3 retires routes at once (batch size 1), so that the route
        # retirement kill point runs often.
        self.assertEqual(
            "1",
            self.flag_value(
                commands[3], "blob_indirection_route_retirement_batch_size"
            ),
        )
        self.assertEqual(ops // 10, int(self.flag_value(commands[3], "ops_per_thread")))
        # Mode 3 has no file write kill point to end a compaction loop, so it
        # turns off the options that can cause one, even when the command line
        # sets them (mode 0 keeps them). A run that turns blob indirection on
        # without a flag needs this.
        self.assertEqual(
            "00:00-23:59", self.flag_value(commands[0], "daily_offpeak_time_utc")
        )
        self.assertEqual("2", self.flag_value(commands[0], "compaction_ttl"))
        self.assertEqual("", self.flag_value(commands[3], "daily_offpeak_time_utc"))
        self.assertEqual(
            "0", self.flag_value(commands[3], "periodic_compaction_seconds")
        )
        self.assertEqual("0", self.flag_value(commands[3], "compaction_ttl"))

    def test_blob_indirection_flags_avoid_compaction_loops_in_every_iteration(
        self,
    ):
        # With a blob indirection flag, every whitebox iteration uses no
        # offpeak window, a periodic_compaction_seconds and a compaction_ttl
        # of 0 or 1800, a read_fault_one_in and a metadata_read_fault_one_in of
        # 0 or 1000, and the non-batched test. Eight commands cover kill modes
        # 0-3 twice.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest()
                args = self.build_mode_args(
                    test_type="whitebox", duration=3600, **{flag: True}
                )
                commands = self.run_whitebox_commands(db_crashtest, args, count=8)
                for index, cmd in enumerate(commands):
                    with self.subTest(command=index):
                        self.assertEqual(
                            "", self.flag_value(cmd, "daily_offpeak_time_utc")
                        )
                        self.assertIn(
                            self.flag_value(cmd, "periodic_compaction_seconds"),
                            ("0", "1800"),
                        )
                        self.assertIn(
                            self.flag_value(cmd, "compaction_ttl"), ("0", "1800")
                        )
                        self.assertEqual(
                            "0", self.flag_value(cmd, "test_batches_snapshots")
                        )
                        self.assertIn(
                            self.flag_value(cmd, "read_fault_one_in"), ("0", "1000")
                        )
                        self.assertIn(
                            self.flag_value(cmd, "metadata_read_fault_one_in"),
                            ("0", "1000"),
                        )
                        self.assertEqual("1", self.flag_value(cmd, "statistics"))
                        self.assertEqual("-1", self.flag_value(cmd, "open_files"))
        # A value given on the command line wins over these defaults.
        with self.subTest(explicit_values=True):
            db_crashtest = self.load_db_crashtest()
            args = self.build_mode_args(
                test_type="whitebox",
                test_blob_indirection=True,
                test_batches_snapshots=1,
                compaction_ttl=2,
                read_fault_one_in=32,
                metadata_read_fault_one_in=32,
            )
            params = db_crashtest.gen_cmd_params(args)
            self.assertEqual(1, params["test_batches_snapshots"])
            self.assertEqual(2, params["compaction_ttl"])
            self.assertEqual(32, params["read_fault_one_in"])
            self.assertEqual(32, params["metadata_read_fault_one_in"])

    def run_whitebox_to_end(self, db_crashtest, args, stdout_text, runs=1):
        # Runs whitebox_crash_main() to its normal end after `runs` db_stress
        # commands: the fake execute_cmd() returns `stdout_text` as each
        # command's output, and the last command moves a fake clock past the
        # duration. Returns what the script printed.
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)
        assert runs >= 1
        clock = [db_crashtest.time.time()]
        calls = [0]

        def fake_execute_cmd(
            cmd, timeout=None, timeout_pstack=False, expected_to_timeout=True
        ):
            calls[0] += 1
            if calls[0] == runs:
                clock[0] += 2 * args.duration
            return (False, 0, stdout_text, "", 123)

        db_crashtest.execute_cmd = fake_execute_cmd
        db_crashtest.print_fault_injection_log = lambda pid: None
        output = io.StringIO()
        with redirect_stdout(output), mock.patch.object(
            db_crashtest.time, "sleep", lambda seconds: None
        ), mock.patch.object(
            db_crashtest.time, "time", side_effect=lambda: clock[0]
        ), mock.patch.object(
            db_crashtest,
            "cleanup_after_success",
            lambda finalized_params, unknown_args: None,
        ):
            db_crashtest.whitebox_crash_main(args, [])
        return output.getvalue()

    def test_blob_indirection_whitebox_warns_without_indirect_blob_gc(self):
        # With a blob indirection flag, a whitebox run of at least
        # BLOB_INDIRECTION_MIN_RUNS_FOR_GC_WARNING (10) db_stress runs in which
        # no run shows that indirect blob GC ran ends with a warning, because
        # GC may have stopped running. A start line with at least one
        # relocation file, or an end-of-run line with at least one collected
        # input file, with or without a [db_N] label, means no warning.
        # Without a flag there is no warning. Each case below has 10 runs; the
        # case with fewer runs is in
        # test_blob_indirection_whitebox_info_line_after_few_runs.
        warning = "WARNING: no db_stress run in this whitebox run showed"
        no_files = (
            "Blob indirection state: 0 relocation files, 0 lost relocation "
            "files, 0 routes\n"
        )
        some_files = (
            "[db_1] Blob indirection state: 3 relocation files, 0 lost "
            "relocation files, 12 routes\n"
        )
        no_gc = (
            "Blob indirection GC: 0 input files collected, 0 relocation files "
            "written, 0 routes retired\n"
        )
        some_gc = (
            "[db_0] Blob indirection GC: 470 input files collected, 0 "
            "relocation files written, 0 routes retired\n"
        )
        for flag, stdout_text, expect_warning in (
            ({"test_blob_indirection": True}, no_files + no_gc, True),
            ({"test_blob_indirection_toggle": True}, "", True),
            ({"test_blob_indirection": True}, no_files + some_files, False),
            ({"test_blob_indirection_toggle": True}, some_files, False),
            ({"test_blob_indirection": True}, no_files + some_gc, False),
            ({}, "", False),
        ):
            with self.subTest(flag=flag, stdout_text=stdout_text):
                db_crashtest = self.load_db_crashtest()
                args = self.build_mode_args(test_type="whitebox", duration=3600, **flag)
                output = self.run_whitebox_to_end(
                    db_crashtest, args, stdout_text, runs=10
                )
                self.assertEqual(expect_warning, warning in output)
                self.assertNotIn("INFO: no db_stress run", output)

    def test_blob_indirection_whitebox_info_line_after_few_runs(self):
        # With fewer than BLOB_INDIRECTION_MIN_RUNS_FOR_GC_WARNING (10)
        # db_stress runs and no GC shown, the run prints an info line with
        # the number of runs instead of the warning, because GC needs garbage
        # from the first runs. With 10 runs it warns.
        for runs, expect_warning in ((1, False), (9, False), (10, True)):
            with self.subTest(runs=runs):
                db_crashtest = self.load_db_crashtest()
                self.assertEqual(
                    10, db_crashtest.BLOB_INDIRECTION_MIN_RUNS_FOR_GC_WARNING
                )
                args = self.build_mode_args(
                    test_type="whitebox", duration=3600, test_blob_indirection=True
                )
                output = self.run_whitebox_to_end(db_crashtest, args, "", runs=runs)
                self.assertEqual(
                    expect_warning,
                    "WARNING: no db_stress run in this whitebox run showed" in output,
                )
                self.assertEqual(
                    not expect_warning,
                    "(this run had {})".format(runs) in output,
                )

    def test_blob_indirection_kill_modes_use_smaller_ops_per_thread(self):
        # Kill modes 0-2 use 100 times ops_per_thread, so they almost always
        # end at a kill point. With a blob indirection flag they use
        # ops_per_thread divided by BLOB_INDIRECTION_KILL_MODE_OPS_DIVISOR (5),
        # so that an iteration that reaches no kill point still ends. The
        # first three commands are kill modes 0, 1 and 2.
        for flag, flag_set in (
            ({}, False),
            ({"test_blob_indirection": True}, True),
            ({"test_blob_indirection_toggle": True}, True),
        ):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest()
                self.assertEqual(5, db_crashtest.BLOB_INDIRECTION_KILL_MODE_OPS_DIVISOR)
                ops = db_crashtest.whitebox_default_params["ops_per_thread"]
                expected = ops // 5 if flag_set else 100 * ops
                args = self.build_mode_args(test_type="whitebox", duration=3600, **flag)
                commands = self.run_whitebox_commands(db_crashtest, args, count=3)
                for index, cmd in enumerate(commands):
                    with self.subTest(command=index):
                        self.assertIsNotNone(self.flag_value(cmd, "kill_random_test"))
                        self.assertEqual(
                            expected, int(self.flag_value(cmd, "ops_per_thread"))
                        )

    def test_blob_indirection_rule_turns_option_off_in_finalize(self):
        # finalize_and_sanitize() applies the blob indirection rules that
        # db_stress checks: blob files on, no blob direct write, no stacked
        # BlobDB, no FIFO compaction (compaction_style 2), at least two levels
        # (universal compaction, style 1, and no compaction style, style 3,
        # with num_levels=1 have one level; leveled compaction, style 0, always
        # gets two), and no full external table format. If one of them is
        # broken, it sets both
        # enable_blob_indirection and allow_setting_blob_indirection_dynamically
        # to 0. The test runs each case for both --test_blob_indirection and
        # --test_blob_indirection_toggle. Without the FIFO case, a whitebox run
        # with a flag would fail when it reaches check mode 2 (FIFO), because
        # db_stress rejects blob indirection with FIFO compaction. The last case
        # keeps the option on, so the test also fails if the rule always turns
        # the option off.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            for override, expect_on in (
                ({"compaction_style": 2}, False),
                ({"enable_blob_files": 0}, False),
                ({"enable_blob_direct_write": 1}, False),
                ({"use_blob_db": 1}, False),
                ({"use_full_external_table": 1}, False),
                ({"compaction_style": 1, "num_levels": 1}, False),
                ({"compaction_style": 3, "num_levels": 1}, False),
                ({"compaction_style": 0, "num_levels": 1}, True),
                ({"compaction_style": 1, "num_levels": 2}, True),
                ({"compaction_style": 1}, True),
            ):
                with self.subTest(flag=flag, override=override):
                    db_crashtest = self.load_db_crashtest()
                    db_crashtest.random.seed(1)
                    args = self.build_mode_args(test_type="whitebox", **{flag: True})
                    params = db_crashtest.gen_cmd_params(args)
                    # In-place updates are drawn at random, and
                    # finalize_and_sanitize() rejects them with blob direct
                    # write, so the test turns them off.
                    _, finalized = db_crashtest.gen_cmd(
                        self.build_params(
                            params, dict(override, inplace_update_support=0)
                        ),
                        [],
                    )
                    option_flag = (
                        "enable_blob_indirection"
                        if flag == "test_blob_indirection"
                        else "allow_setting_blob_indirection_dynamically"
                    )
                    self.assertEqual(1 if expect_on else 0, finalized[option_flag])
                    if not expect_on:
                        self.assertEqual(0, finalized["enable_blob_indirection"])
                        self.assertEqual(
                            0,
                            finalized["allow_setting_blob_indirection_dynamically"],
                        )

    def test_blob_indirection_kill_mode_3_needs_finalized_blob_indirection(self):
        # Kill mode 3 is decided on the finalized parameters. Here blob files
        # are on for the first three commands and off for the fourth (the
        # switch happens after the third command ran), so
        # finalize_and_sanitize() turns blob indirection off for the fourth
        # command. That command must use kill mode 0 instead of kill mode 3,
        # which would never kill without blob indirection.
        db_crashtest = self.load_db_crashtest()
        blob_files_on = [True]

        def enable_blob_files():
            return 1 if blob_files_on[0] else 0

        def turn_blob_files_off_after_third_command(index):
            if index == 2:
                blob_files_on[0] = False

        args = self.build_mode_args(
            test_type="whitebox",
            test_blob_indirection=True,
            duration=3600,
            enable_blob_files=enable_blob_files,
        )
        commands = self.run_whitebox_commands(
            db_crashtest,
            args,
            count=4,
            after_command=turn_blob_files_off_after_third_command,
        )
        self.assertEqual("1", self.flag_value(commands[2], "enable_blob_indirection"))
        self.assertEqual("0", self.flag_value(commands[3], "enable_blob_indirection"))
        self.assertEqual(
            self.flag_value(commands[0], "ops_per_thread"),
            self.flag_value(commands[3], "ops_per_thread"),
        )
        self.assertEqual(
            self.flag_value(commands[0], "kill_random_test"),
            self.flag_value(commands[3], "kill_random_test"),
        )
        self.assertFalse(
            any(arg.startswith("--kill_exclude_prefixes=") for arg in commands[3])
        )

    def test_blob_indirection_flags_shorten_whitebox_check_modes(self):
        # With a blob indirection flag, the whitebox iterations that are not
        # killed (check modes 1-3) run a tenth of their usual ops_per_thread.
        # After the first command the fake clock moves past half of the
        # duration, so the second command is check mode 1 (universal
        # compaction), which normally uses the plain ops_per_thread.
        for flag, divisor in (
            ({}, 1),
            ({"test_blob_indirection": True}, 10),
            ({"test_blob_indirection_toggle": True}, 10),
        ):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest()
                clock = [db_crashtest.time.time()]

                def advance_clock(index, clock=clock):
                    if index == 0:
                        clock[0] += 1801

                args = self.build_mode_args(test_type="whitebox", duration=3600, **flag)
                with mock.patch.object(
                    db_crashtest.time, "time", side_effect=lambda: clock[0]
                ):
                    commands = self.run_whitebox_commands(
                        db_crashtest, args, count=2, after_command=advance_clock
                    )
                ops = db_crashtest.whitebox_default_params["ops_per_thread"]
                self.assertEqual(
                    "1", self.flag_value(commands[1], "compaction_style")
                )
                self.assertEqual(
                    ops // divisor,
                    int(self.flag_value(commands[1], "ops_per_thread")),
                )

    def test_blob_indirection_flags_never_pick_one_level_universal(self):
        # Whitebox check mode 1 (universal compaction) picks num_levels=1 at
        # random, half of the time. Blob indirection rejects one level, so with
        # a blob indirection flag it must never pick it. The test runs check
        # mode 1 with several fixed seeds. Without a flag, at least one seed
        # picks num_levels=1, which shows that the seeds reach the draw. With a
        # flag, no seed picks it.
        def num_levels_values(cmd):
            return [
                arg.split("=", 1)[1]
                for arg in cmd
                if arg.startswith("--num_levels=")
            ]

        for flag in (
            {},
            {"test_blob_indirection": True},
            {"test_blob_indirection_toggle": True},
        ):
            with self.subTest(flag=flag):
                picked_one_level = 0
                for seed in range(8):
                    db_crashtest = self.load_db_crashtest()
                    clock = [db_crashtest.time.time()]

                    def advance_clock(index, clock=clock):
                        if index == 0:
                            clock[0] += 1801

                    args = self.build_mode_args(
                        test_type="whitebox", duration=3600, **flag
                    )
                    with mock.patch.object(
                        db_crashtest.time, "time", side_effect=lambda: clock[0]
                    ), mock.patch.object(
                        db_crashtest,
                        "apply_random_seed_per_iteration",
                        lambda seed=seed, db_crashtest=db_crashtest: (
                            db_crashtest.random.seed(seed)
                        ),
                    ):
                        commands = self.run_whitebox_commands(
                            db_crashtest, args, count=2, after_command=advance_clock
                        )
                    self.assertEqual(
                        "1", self.flag_value(commands[1], "compaction_style")
                    )
                    if "1" in num_levels_values(commands[1]):
                        picked_one_level += 1
                if flag:
                    self.assertEqual(0, picked_one_level)
                else:
                    self.assertGreater(picked_one_level, 0)

    def test_blob_indirection_params_do_not_depend_on_wall_clock_time(self):
        # A per-iteration seed must reproduce the parameters of an iteration,
        # so the blob indirection profile must not depend on how long the run
        # has been going. The second call runs one hour later.
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args(test_type="blackbox", test_blob_indirection=True)
        start = db_crashtest.time.time()
        results = []
        for offset in (0, 3600):
            db_crashtest.random.seed(1234)
            with mock.patch.object(
                db_crashtest.time, "time", return_value=start + offset
            ):
                params = db_crashtest.gen_cmd_params(args)
                results.append(
                    {k: (v() if callable(v) else v) for k, v in sorted(params.items())}
                )
        self.assertEqual(results[0], results[1])

    def test_blob_indirection_profiles_draw_no_random_number_at_load(self):
        # Loading db_crashtest.py draws random numbers for some module-level
        # parameters. The blob indirection profiles must draw none, so that
        # every crash test without a flag gets the same module-level draws,
        # and so the same parameters for a given --initial_random_seed_override,
        # as without the profiles. The test records the source line of each
        # call to the random module that db_crashtest.py makes while it loads.
        with open(_DB_CRASHTEST_PATH) as f:
            lines = f.read().split("\n")
        # 1-based line numbers of the two profiles: from the start of
        # blob_indirection_params to the line before the next profile.
        first = lines.index("blob_indirection_params = {") + 1
        last = lines.index("blob_direct_write_params = {")
        self.assertLess(first, last)
        called_from = []

        def recorder(original):
            def wrapper(*args, **kwargs):
                frame = sys._getframe(1)
                if frame.f_code.co_filename == _DB_CRASHTEST_PATH:
                    called_from.append(frame.f_lineno)
                return original(*args, **kwargs)

            return wrapper

        names = ("choice", "choices", "randint", "random", "randrange", "uniform")
        with contextlib.ExitStack() as stack:
            for name in names:
                stack.enter_context(
                    mock.patch.object(
                        random_module, name, recorder(getattr(random_module, name))
                    )
                )
            self.load_db_crashtest()
        # Other module-level parameters do draw at load, so the recorder works.
        self.assertTrue(called_from)
        self.assertEqual([], [line for line in called_from if first <= line <= last])

    def test_blob_indirection_profiles_keep_random_state_of_main(self):
        # main() calls the parameter lambdas to pick argument types. It calls
        # the blob indirection profiles' lambdas with the random state saved
        # and restored, so a crash test without a flag starts with the same
        # random state as without the profiles. The fake blackbox_crash_main()
        # records the random state when main() starts the crash test. The
        # second load empties the two profiles, as if they did not exist.
        states = []
        for empty_profiles in (False, True):
            db_crashtest = self.load_db_crashtest(
                ["blackbox", "--initial_random_seed_override=12345"]
            )
            self.register_expected_values_dir_cleanup(db_crashtest)
            self.register_diagnostics_dir_cleanup(db_crashtest)
            if empty_profiles:
                db_crashtest.blob_indirection_params = {}
                db_crashtest.blob_indirection_toggle_params = {}

            def record_state(args, unknown_args, db_crashtest=db_crashtest):
                states.append(db_crashtest.random.getstate())

            db_crashtest.blackbox_crash_main = record_state
            with redirect_stdout(io.StringIO()):
                db_crashtest.main()
        self.assertEqual(2, len(states))
        self.assertEqual(states[0], states[1])

    def test_blob_indirection_profile_keys_accept_command_line_values(self):
        # main() registers the keys that only the blob indirection profiles
        # have as command line options, with their types. A value given on the
        # command line then replaces the profile's value.
        db_crashtest = self.load_db_crashtest(
            [
                "blackbox",
                "--test_blob_indirection",
                "--blob_indirection_route_retirement_batch_size=8",
                "--indirect_blob_gc_garbage_ratio=0.5",
            ]
        )
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)
        results = []

        def record_params(args, unknown_args):
            results.append((args, unknown_args, db_crashtest.gen_cmd_params(args)))

        db_crashtest.blackbox_crash_main = record_params
        with redirect_stdout(io.StringIO()):
            db_crashtest.main()
        self.assertEqual(1, len(results))
        args, unknown_args, params = results[0]
        self.assertEqual([], unknown_args)
        self.assertEqual(8, args.blob_indirection_route_retirement_batch_size)
        self.assertEqual(8, params["blob_indirection_route_retirement_batch_size"])
        self.assertEqual(0.5, params["indirect_blob_gc_garbage_ratio"])

    def test_blob_indirection_flags_pick_max_key_once_per_run(self):
        # With either flag, gen_cmd_params() picks max_key from 10000 and
        # 100000 as a plain value, so that it stays the same across restarts.
        # A value given on the command line is kept. Without a flag, max_key
        # comes from the regular crash test parameters.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest()
                seen = set()
                for seed in range(40):
                    db_crashtest.random.seed(seed)
                    args = self.build_mode_args(test_type="whitebox", **{flag: True})
                    value = db_crashtest.gen_cmd_params(args)["max_key"]
                    self.assertFalse(callable(value))
                    seen.add(value)
                self.assertEqual({10000, 100000}, seen)
                args = self.build_mode_args(
                    test_type="whitebox", max_key=2500000, **{flag: True}
                )
                self.assertEqual(2500000, db_crashtest.gen_cmd_params(args)["max_key"])
        with self.subTest(flag=None):
            db_crashtest = self.load_db_crashtest()
            args = self.build_mode_args(test_type="whitebox")
            self.assertEqual(
                db_crashtest.default_params["max_key"],
                db_crashtest.gen_cmd_params(args)["max_key"],
            )

    def test_blob_indirection_profiles_pick_route_retirement_batch_sizes(self):
        # Both profiles pick the route retirement batch size from 1 (routes
        # are removed at once), 8 (the half-batch rule fires on small
        # selections) and 64 (the RocksDB batch size).
        db_crashtest = self.load_db_crashtest()
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            args = self.build_mode_args(test_type="blackbox", **{flag: True})
            seen = set()
            for seed in range(100):
                db_crashtest.random.seed(seed)
                params = db_crashtest.gen_cmd_params(args)
                value = params["blob_indirection_route_retirement_batch_size"]
                seen.add(value() if callable(value) else value)
            self.assertEqual({1, 8, 64}, seen, flag)

    def test_blob_indirection_profiles_set_read_coalesce_bytes(self):
        # Both blob indirection profiles pick the indirect blob GC read gap
        # from the listed sizes: 0, the 1 MB read limit, and sizes between.
        db_crashtest = self.load_db_crashtest()
        allowed = {0, 4096, 16384, 65536, 1048576}
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            args = self.build_mode_args(test_type="blackbox", **{flag: True})
            seen = set()
            for seed in range(200):
                db_crashtest.random.seed(seed)
                params = db_crashtest.gen_cmd_params(args)
                self.assertIn(
                    "indirect_blob_gc_read_coalesce_bytes", params, flag
                )
                value = params["indirect_blob_gc_read_coalesce_bytes"]
                seen.add(value() if callable(value) else value)
            self.assertEqual(seen, allowed, flag)

    def test_blob_indirection_profiles_set_metadata_check_frequency(self):
        # Both blob indirection profiles pick how often db_stress runs the
        # blob reference metadata check: 0 (only after the first open and at
        # the end), 10000 or 100000 operations.
        db_crashtest = self.load_db_crashtest()
        allowed = {0, 10000, 100000}
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            args = self.build_mode_args(test_type="blackbox", **{flag: True})
            seen = set()
            for seed in range(100):
                db_crashtest.random.seed(seed)
                params = db_crashtest.gen_cmd_params(args)
                self.assertIn(
                    "verify_blob_reference_metadata_one_in", params, flag
                )
                value = params["verify_blob_reference_metadata_one_in"]
                seen.add(value() if callable(value) else value)
            self.assertEqual(seen, allowed, flag)

    def test_blob_indirection_flags_reject_incompatible_flavors(self):
        for flavor in (
            "--test_multiops_txn",
            "--test_tiered_storage",
            "--test_best_efforts_recovery",
            "--test_full_external_table",
            "--cf_lifecycle",
        ):
            for flag in ("--test_blob_indirection", "--test_blob_indirection_toggle"):
                with self.subTest(flavor=flavor, flag=flag):
                    db_crashtest = self.load_db_crashtest(["blackbox", flavor, flag])

                    # Without the check, main() would go on to start a real
                    # crash test. Fail fast instead.
                    def must_not_run(*args, **kwargs):
                        raise AssertionError("main() did not reject the flags")

                    db_crashtest.blackbox_crash_main = must_not_run
                    db_crashtest.whitebox_crash_main = must_not_run
                    with mock.patch.object(sys, "stderr", io.StringIO()):
                        with self.assertRaisesRegex(SystemExit, "2"):
                            db_crashtest.main()

    def test_both_blob_indirection_flags_are_rejected(self):
        db_crashtest = self.load_db_crashtest(
            ["blackbox", "--test_blob_indirection", "--test_blob_indirection_toggle"]
        )

        def must_not_run(*args, **kwargs):
            raise AssertionError("main() did not reject the flags")

        db_crashtest.blackbox_crash_main = must_not_run
        db_crashtest.whitebox_crash_main = must_not_run
        with mock.patch.object(sys, "stderr", io.StringIO()):
            with self.assertRaisesRegex(SystemExit, "2"):
                db_crashtest.main()

    def test_blob_indirection_flags_skip_random_blob_override(self):
        # With a blob indirection flag, the 10% blob override is not drawn, so
        # no key of another blob profile stays in the command. The fake
        # random.choice() records every list of profiles (dicts) it is given.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest()
                profile_lists = []

                def pick(values):
                    if values == [0] * 9 + [1]:
                        return 1
                    if isinstance(values[0], dict):
                        profile_lists.append(values)
                    return values[0]

                args = self.build_mode_args(test_type="blackbox", **{flag: True})
                with mock.patch.object(db_crashtest.random, "choice", side_effect=pick):
                    db_crashtest.gen_cmd_params(args)
                self.assertEqual([], profile_lists)

    def test_finalize_rejects_inplace_update_support_with_profile_conflict(self):
        db_crashtest = self.load_db_crashtest()
        for conflict in (
            {"use_txn": 1},
            {"memtablerep": "vector"},
            {"memtablerep": "sorted_hash"},
        ):
            with self.subTest(conflict=conflict):
                params = self.build_params(
                    db_crashtest.default_params,
                    dict(conflict, inplace_update_support=1),
                )
                with self.assertRaises(ValueError):
                    db_crashtest.finalize_and_sanitize(params)

    def test_sorted_hash_keeps_timestamps_off(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "inplace_update_support": 0,
                "memtablerep": "sorted_hash",
                "user_timestamp_size": 8,
            },
        )
        _, finalized = db_crashtest.gen_cmd(params, [])
        self.assertEqual(0, finalized["inplace_update_support"])
        self.assertEqual(0, finalized["user_timestamp_size"])
        self.assertEqual("sorted_hash", finalized["memtablerep"])

    def test_concurrent_memtable_write_is_randomized_across_flavors(self):
        db_crashtest = self.load_db_crashtest()
        # Fix the values drawn once per series, so that every flavor below is
        # one that can use concurrent memtable writes.
        series_params = {
            "inplace_update_support": 0,
            "test_best_efforts_recovery": 0,
        }
        flavors = {
            "default": {},
            "wc_txn": dict(
                db_crashtest.txn_params,
                txn_write_policy=0,
                unordered_write=0,
                commit_bypass_memtable_one_in=0,
            ),
            "optimistic_txn": db_crashtest.optimistic_txn_params,
            "persisted_ts": dict(
                db_crashtest.ts_params, persist_user_defined_timestamps=1
            ),
            "tiered": db_crashtest.tiered_params,
            "best_efforts_recovery": db_crashtest.best_efforts_recovery_params,
        }
        for memtablerep in ("skip_list", "vector", "sorted_hash"):
            flavors["cf_consistency_" + memtablerep] = dict(
                db_crashtest.cf_consistency_params, memtablerep=memtablerep
            )
        for name, flavor_params in flavors.items():
            with self.subTest(flavor=name):
                base = dict(db_crashtest.default_params)
                base.update(flavor_params)
                base.update(series_params)
                seen = set()
                for seed in range(32):
                    db_crashtest.random.seed(seed)
                    finalized = db_crashtest.finalize_and_sanitize(
                        self.build_params(base)
                    )
                    seen.add(finalized["allow_concurrent_memtable_write"])
                self.assertEqual({0, 1}, seen)

    def test_finalize_concurrent_memtable_write_rules(self):
        db_crashtest = self.load_db_crashtest()
        base = dict(
            db_crashtest.default_params,
            inplace_update_support=0,
            test_best_efforts_recovery=0,
            allow_concurrent_memtable_write=1,
        )
        cases = [
            ({}, 1),
            ({"memtablerep": "vector"}, 1),
            ({"memtablerep": "sorted_hash"}, 1),
            ({"use_txn": 1, "commit_bypass_memtable_one_in": 0}, 1),
            ({"use_txn": 1, "use_optimistic_txn": 1}, 1),
            ({"user_timestamp_size": 8, "persist_user_defined_timestamps": 1}, 1),
            ({"best_efforts_recovery": 1}, 1),
            # Rejected together with concurrent memtable writes by RocksDB or
            # db_stress, or kept apart by the crash test.
            ({"memtablerep": "prefix_hash", "prefix_size": 8}, 0),
            ({"inplace_update_support": 1}, 0),
            ({"user_timestamp_size": 8, "persist_user_defined_timestamps": 0}, 0),
            ({"enable_blob_direct_write": 1}, 0),
            ({"use_txn": 1, "commit_bypass_memtable_one_in": 100}, 0),
            # unordered_write requires concurrent memtable writes.
            (
                {
                    "allow_concurrent_memtable_write": 0,
                    "use_txn": 1,
                    "txn_write_policy": 1,
                    "unordered_write": 1,
                    "create_timestamped_snapshot_one_in": 0,
                },
                1,
            ),
        ]
        for overrides, expected in cases:
            with self.subTest(overrides=overrides):
                finalized = db_crashtest.finalize_and_sanitize(
                    self.build_params(base, overrides)
                )
                self.assertEqual(expected, finalized["allow_concurrent_memtable_write"])
                if expected == 0:
                    self.assertEqual(0, finalized.get("unordered_write", 0))

    def test_finalize_disables_sqfc_range_queries_with_range_conversion(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "test_batches_snapshots": 0,
                "use_multiscan": 0,
                "use_sqfc_for_range_queries": 1,
                "min_tombstones_for_range_conversion": 2,
                "inplace_update_support": 0,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(2, finalized["min_tombstones_for_range_conversion"])
        self.assertEqual(0, finalized["use_sqfc_for_range_queries"])

    def test_finalize_enables_atomic_replace_ingestion_for_universal(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "acquire_snapshot_one_in": 100,
                "compaction_style": 1,
                "disable_wal": 0,
                "enable_blob_direct_write": 0,
                "ingest_external_file_atomic_replace_one_in": 1,
                "ingest_external_file_one_in": 1,
                "manual_wal_flush_one_in": 0,
                "sync_fault_injection": 0,
                "test_batches_snapshots": 0,
                "user_timestamp_size": 0,
                "use_multiscan": 0,
            },
        )

        command, finalized = db_crashtest.gen_cmd(params, [])

        self.assertEqual(1, finalized["ingest_external_file_atomic_replace_one_in"])
        self.assertEqual(0, finalized["acquire_snapshot_one_in"])
        self.assertIn("--ingest_external_file_atomic_replace_one_in=1", command)

    def test_compaction_style_is_picked_per_series(self):
        # (args, compaction styles picked, styles picked with num_levels=1)
        cases = (
            ({"test_type": "blackbox"}, {0, 1, 2}, {1}),
            ({"test_type": "whitebox", "txn": True}, {0, 1, 2}, {1}),
            ({"test_type": "blackbox", "test_tiered_storage": True}, {0, 1}, set()),
            ({"test_type": "liveness"}, {0}, set()),
            ({"test_type": "blackbox", "cf_lifecycle": True}, {0}, set()),
            (
                {"test_type": "blackbox", "test_full_external_table": True},
                {0},
                set(),
            ),
        )
        for overrides, expected_styles, expected_single_level in cases:
            with self.subTest(overrides=overrides):
                db_crashtest = self.load_db_crashtest()
                args = self.build_mode_args(**overrides)
                styles = set()
                single_level = set()
                with mock.patch.object(db_crashtest, "random", random.Random(0)):
                    for _ in range(200):
                        params = db_crashtest.gen_cmd_params(args)
                        styles.add(params["compaction_style"])
                        if params.get("num_levels") == 1:
                            single_level.add(params["compaction_style"])
                self.assertEqual(expected_styles, styles)
                self.assertEqual(expected_single_level, single_level)

    def draw_compaction_styles(self, seeds, args, unknown_params=None):
        # Returns one (compaction_style, num_levels) pair per seed, as drawn by
        # gen_cmd_params(). The module is loaded with a fixed initial seed, so
        # that its values drawn at load time are the same in every run.
        db_crashtest = self.load_db_crashtest(["--initial_random_seed_override=12345"])
        draws = []
        for seed in seeds:
            db_crashtest.random.seed(seed)
            params = db_crashtest.gen_cmd_params(args, unknown_params)
            draws.append((params["compaction_style"], params.get("num_levels")))
        return draws

    def test_blob_indirection_flags_never_draw_fifo_or_one_level(self):
        # finalize_and_sanitize() turns blob indirection off for FIFO
        # compaction (compaction_style 2) and for one level (universal
        # compaction, style 1, with num_levels=1). So with a blob indirection
        # flag, gen_cmd_params() draws only leveled or universal compaction
        # and never num_levels=1, so that every such run keeps blob
        # indirection on.
        #
        # Without a flag, the draw must stay the same. The expected values
        # below were recorded for seeds 0 to 39 with the draw that picks
        # leveled, universal or FIFO with weights 14:5:1, and num_levels=1 for
        # half of the universal runs. "1s" means universal with num_levels=1.
        # They include FIFO and num_levels=1, which shows that the same seeds
        # would pick them if the flag did not prevent it.
        expected_without_flag = (
            "0 1 0 1 0 0 1s 0 0 2 0 1s 0 0 2 0 1s 0 0 1 "
            "0 0 0 0 1 0 0 0 0 0 0 1 0 0 0 0 0 2 0 0"
        ).split()
        for test_type in ("blackbox", "whitebox"):
            with self.subTest(test_type=test_type, flag=None):
                draws = self.draw_compaction_styles(
                    range(40), self.build_mode_args(test_type=test_type)
                )
                self.assertEqual(
                    expected_without_flag,
                    [
                        str(style) + ("s" if num_levels == 1 else "")
                        for style, num_levels in draws
                    ],
                )
            for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
                with self.subTest(test_type=test_type, flag=flag):
                    draws = self.draw_compaction_styles(
                        range(200),
                        self.build_mode_args(test_type=test_type, **{flag: True}),
                    )
                    self.assertEqual({0, 1}, {style for style, _ in draws})
                    self.assertNotIn(1, {num_levels for _, num_levels in draws})

    def test_blob_indirection_flags_keep_explicit_compaction_style_and_levels(
        self,
    ):
        # With a blob indirection flag, an explicit --compaction_style or
        # --num_levels is kept and reaches finalize_and_sanitize(), which
        # turns blob indirection off for FIFO and for one level. num_levels is
        # not a parsed argument: it is an unknown argument that goes to
        # db_stress, in either the --num_levels=<value> or the
        # --num_levels <value> form. The last two cases keep blob
        # indirection on, so the test also fails if the option is always
        # turned off.
        for flag in ("test_blob_indirection", "test_blob_indirection_toggle"):
            option_flag = (
                "enable_blob_indirection"
                if flag == "test_blob_indirection"
                else "allow_setting_blob_indirection_dynamically"
            )
            for compaction_style, unknown_params, num_levels, expect_on in (
                (2, [], None, False),
                (1, ["--num_levels=1"], 1, False),
                (1, ["--num_levels", "1"], 1, False),
                (1, ["--num_levels=3"], 3, True),
                (1, [], None, True),
            ):
                with self.subTest(
                    flag=flag,
                    compaction_style=compaction_style,
                    unknown_params=unknown_params,
                ):
                    args = self.build_mode_args(
                        test_type="blackbox",
                        compaction_style=compaction_style,
                        **{flag: True},
                    )
                    for seed in range(20):
                        db_crashtest = self.load_db_crashtest()
                        db_crashtest.random.seed(seed)
                        params = db_crashtest.gen_cmd_params(args, unknown_params)
                        self.assertEqual(compaction_style, params["compaction_style"])
                        self.assertEqual(num_levels, params.get("num_levels"))
                        # In-place updates are drawn at random, and
                        # finalize_and_sanitize() turns them off or rejects
                        # them with some blob options, so the test turns them
                        # off.
                        _, finalized = db_crashtest.gen_cmd(
                            self.build_params(params, {"inplace_update_support": 0}),
                            unknown_params,
                        )
                        self.assertEqual(1 if expect_on else 0, finalized[option_flag])

    def test_explicit_fifo_compaction_style_is_sanitized(self):
        db_crashtest = self.load_db_crashtest(["blackbox", "--compaction_style=2"])
        with mock.patch.object(db_crashtest, "blackbox_crash_main") as crash_main:
            db_crashtest.main()
        args, unknown_args = crash_main.call_args.args
        self.assertEqual([], unknown_args)

        params = db_crashtest.gen_cmd_params(args, unknown_args)
        finalized = db_crashtest.finalize_and_sanitize(self.build_params(params))

        self.assertEqual(2, finalized["compaction_style"])
        # The expected state cannot track files FIFO drops, so neither TTL nor
        # the size limits may drop any during a series.
        self.assertEqual(0, finalized["compaction_ttl"])
        self.assertEqual(
            100 * 1024, finalized["fifo_compaction_max_table_files_size_mb"]
        )
        self.assertIn(
            finalized["fifo_compaction_max_data_files_size_mb"], (0, 100 * 1024)
        )
        # Rejected by DB::Open() with FIFO.
        self.assertEqual(0, finalized["open_files_async"])

    def test_finalize_disables_atomic_replace_ingestion_when_incompatible(self):
        db_crashtest = self.load_db_crashtest()
        for overrides in (
            {"compaction_style": 0, "ingest_external_file_one_in": 1},
            {"compaction_style": 1, "ingest_external_file_one_in": 0},
            {
                "compaction_style": 1,
                "ingest_external_file_one_in": 1,
                "ingest_external_file_width": 1,
            },
            {
                "compaction_style": 1,
                "ingest_external_file_one_in": 1,
                "persist_user_defined_timestamps": 1,
                "user_timestamp_size": 8,
            },
            {
                "compaction_style": 1,
                "ingest_external_file_one_in": 1,
                "use_multiscan": 1,
            },
        ):
            with self.subTest(overrides=overrides):
                params = self.build_params(
                    db_crashtest.default_params,
                    {
                        "ingest_external_file_atomic_replace_one_in": 1,
                        **overrides,
                    },
                )

                finalized = db_crashtest.finalize_and_sanitize(params)

                self.assertEqual(
                    0, finalized["ingest_external_file_atomic_replace_one_in"]
                )

    def test_finalize_trie_index_mode_rules(self):
        db_crashtest = self.load_db_crashtest()
        for index_mode in range(5):
            with self.subTest(index_mode=index_mode):
                params = self.build_params(
                    db_crashtest.default_params,
                    {
                        "use_trie_index": 1,
                        "index_mode": index_mode,
                        "mmap_read": 1,
                        "index_type": 2,
                        "partition_filters": 1,
                        "backup_one_in": 1000,
                        "test_secondary": 1,
                        "remote_compaction_worker_threads": 0,
                        "format_version": 2,
                    },
                )

                finalized = db_crashtest.finalize_and_sanitize(params)

                self.assertEqual(index_mode, finalized["index_mode"])
                self.assertEqual(0, finalized["mmap_read"])
                if index_mode in (2, 3):
                    self.assertIn(finalized["index_type"], [0, 3])
                    self.assertEqual(0, finalized["partition_filters"])
                    self.assertEqual(0, finalized["backup_one_in"])
                    self.assertEqual(0, finalized["test_secondary"])
                else:
                    self.assertEqual(2, finalized["index_type"])
                    self.assertEqual(1, finalized["partition_filters"])
                    self.assertEqual(1000, finalized["backup_one_in"])
                    self.assertEqual(1, finalized["test_secondary"])
                if index_mode == 3:
                    self.assertGreaterEqual(finalized["format_version"], 6)

    def test_finalize_keeps_remote_compaction_in_trie_index_modes(self):
        db_crashtest = self.load_db_crashtest()
        for index_mode in range(5):
            with self.subTest(index_mode=index_mode):
                params = self.build_params(
                    db_crashtest.default_params,
                    {
                        "use_trie_index": 1,
                        "index_mode": index_mode,
                        "backup_one_in": 0,
                        "test_secondary": 0,
                        "remote_compaction_worker_threads": 8,
                        "enable_blob_direct_write": 0,
                        "use_txn": 0,
                        "inplace_update_support": 0,
                    },
                )

                finalized = db_crashtest.finalize_and_sanitize(params)

                self.assertEqual(8, finalized["remote_compaction_worker_threads"])

    def test_finalize_read_index_rules(self):
        db_crashtest = self.load_db_crashtest()
        # (use_trie_index, index_mode, read_index, expected read_index)
        cases = [
            (1, 2, 1, 1),  # kBuiltin is valid with kCustomDefault
            (1, 3, 1, -1),  # kCustomOnly has only a stub standard index
            (1, 3, 2, 2),
            (0, 1, 1, -1),  # selectors need the trie factory
            (0, 1, 2, -1),
            (0, 1, 0, 0),
        ]
        for use_trie_index, index_mode, read_index, expected in cases:
            with self.subTest(
                use_trie_index=use_trie_index,
                index_mode=index_mode,
                read_index=read_index,
            ):
                params = self.build_params(
                    db_crashtest.default_params,
                    {
                        "use_trie_index": use_trie_index,
                        "index_mode": index_mode,
                        "read_index": read_index,
                    },
                )

                finalized = db_crashtest.finalize_and_sanitize(params)

                self.assertEqual(expected, finalized["read_index"])

    def test_finalize_resets_custom_index_mode_without_trie(self):
        db_crashtest = self.load_db_crashtest()
        for index_mode in (2, 3, 4):
            for overrides in (
                {"use_trie_index": 0},
                # Timestamps disable the trie after the trie rules run.
                {
                    "use_trie_index": 1,
                    "user_timestamp_size": 8,
                    "persist_user_defined_timestamps": 1,
                },
            ):
                with self.subTest(index_mode=index_mode, **overrides):
                    params = self.build_params(
                        db_crashtest.default_params,
                        dict(overrides, index_mode=index_mode, read_index=2),
                    )

                    finalized = db_crashtest.finalize_and_sanitize(params)

                    self.assertEqual(0, finalized["use_trie_index"])
                    self.assertEqual(1, finalized["index_mode"])
                    self.assertEqual(-1, finalized["read_index"])

    def test_sanitize_known_stderr_suppresses_only_known_sigterm_lines(self):
        db_crashtest = self.load_db_crashtest()
        stdout = "Received signal 15 (Terminated)\n"
        stderr = (
            "PosixRandomAccessFile::MultiRead: io_uring_submit_and_wait "
            "returned terminal error: -9.\n"
            "PosixRandomAccessFile::MultiRead: io_uring_submit_and_wait "
            "returned terminal error: -9.\n"
        )

        filtered_stdout, filtered_stderr = db_crashtest.sanitize_known_stderr(
            stdout, stderr, True, {}
        )

        self.assertEqual("", filtered_stderr)
        self.assertEqual(
            stdout + "Ignored known stderr:\n" + stderr,
            filtered_stdout,
        )

    def test_sanitize_known_stderr_suppresses_retryable_wait_cqe(self):
        db_crashtest = self.load_db_crashtest()
        stdout = "Received signal 15 (Terminated)\n"

        # This models blackbox crash test SIGTERM interrupting wait_cqe before
        # the C++ retry path can avoid stderr; only retryable codes are expected.
        for caller in ("Poll", "AbortIO"):
            for err in (-4, -11):
                stderr = f"{caller}: io_uring_wait_cqe failed: {err}\n"
                filtered_stdout, filtered_stderr = (
                    db_crashtest.sanitize_known_stderr(stdout, stderr, True, {})
                )

                self.assertEqual("", filtered_stderr)
                self.assertEqual(
                    stdout + "Ignored known stderr:\n" + stderr,
                    filtered_stdout,
                )

    def test_sanitize_known_stderr_preserves_terminal_wait_cqe(self):
        db_crashtest = self.load_db_crashtest()
        stdout = "Received signal 15 (Terminated)\n"
        stderr = "Poll: io_uring_wait_cqe failed: -5\n"

        # This guards against hiding real io_uring failures: even after SIGTERM,
        # non-retryable wait_cqe errors must remain visible on stderr.
        filtered_stdout, filtered_stderr = db_crashtest.sanitize_known_stderr(
            stdout, stderr, True, {}
        )

        self.assertEqual(stderr, filtered_stderr)
        self.assertEqual(stdout, filtered_stdout)

    def test_sanitize_known_stderr_preserves_other_stderr(self):
        db_crashtest = self.load_db_crashtest()
        stdout = "Received signal 15 (Terminated)\n"
        ignored_line = (
            "PosixRandomAccessFile::MultiRead: io_uring_submit_and_wait "
            "returned terminal error: -9.\n"
        )
        kept_line = "Different stderr line\n"
        stderr = ignored_line + kept_line

        filtered_stdout, filtered_stderr = db_crashtest.sanitize_known_stderr(
            stdout, stderr, True, {}
        )

        self.assertEqual(kept_line, filtered_stderr)
        self.assertEqual(
            stdout + "Ignored known stderr:\n" + ignored_line,
            filtered_stdout,
        )

    def test_sanitize_known_stderr_requires_timeout_and_sigterm_marker(self):
        db_crashtest = self.load_db_crashtest()
        stderr = (
            "PosixRandomAccessFile::MultiRead: io_uring_submit_and_wait "
            "returned terminal error: -9.\n"
        )

        filtered_stdout, filtered_stderr = db_crashtest.sanitize_known_stderr(
            "Received signal 15 (Terminated)\n", stderr, False, {}
        )
        self.assertEqual("Received signal 15 (Terminated)\n", filtered_stdout)
        self.assertEqual(stderr, filtered_stderr)

        filtered_stdout, filtered_stderr = db_crashtest.sanitize_known_stderr(
            "other stdout\n", stderr, True, {}
        )
        self.assertEqual("other stdout\n", filtered_stdout)
        self.assertEqual(stderr, filtered_stderr)

    def test_sanitize_known_stderr_suppresses_only_cachelib_info(self):
        db_crashtest = self.load_db_crashtest()
        stdout = "Crash-recovery verification passed :)\n"
        cachelib_params = {
            "secondary_cache_uri": (
                "cachelibwrapper://cacheName=fbcode_stress_crash;"
                "fileName=/tmp/fbcode_stress_crash_cache;size=104857600"
            )
        }
        cachelib_info = (
            "I1005 18:03:25.419455 26069 SlabAllocator.cpp:110] "
            "CacheLib slab ASAN poisoning is DISABLED\n"
            "I1005 18:03:25.437886 26069 Device.cpp:1153] Cache file: "
            "/tmp/fbcode_stress_crash_cache size: 104857600 truncate: 1\n"
            "I1005 18:03:25.438145 26069 Device.cpp:1220] Cache file "
            "/tmp/fbcode_stress_crash_cache is fallocated from 0 bytes to "
            "104857600 bytes\n"
            "I1005 18:03:25.438421 26069 Device.cpp:1038] Created device with "
            "num_devices 1 size 104857600 block_size 4096,stripe_size 0 "
            "max_write_size 0 max_io_size 0 io_engine sync qdepth 0,"
            "num_fdp_devices 0\n"
            "I1005 18:03:25.488981 26069 RejectRandomAP.cpp:38] "
            "RejectRandomAP: probability 1\n"
            "I1005 18:03:25.489110 26069 NavySetup.cpp:286] "
            "metadataSize: 524288\n"
            "I1005 18:03:25.489446 26069 LruPolicy.cpp:32] "
            "LRU policy: expected 6 regions\n"
            "I1005 18:03:25.498560 26069 SparseMapIndex.cpp:99] "
            "SparseMapIndex was created with numBucketMaps_ = 65536, "
            "totalMutexes_ = 1024\n"
            "I1005 18:03:25.498678 26069 RegionManager.cpp:60] 6 regions, "
            "16777216 bytes each, allowReadDuringReclaim true, directFlush false\n"
            "I1005 18:03:25.500776 26069 Allocator.cpp:41] Enable "
            "priority-based allocation for Allocator. Number of priorities: 1\n"
            "I1005 18:03:25.501036 26069 BlockCache.cpp:257] "
            "Block cache created\n"
            "I1005 18:03:25.501143 26069 EnginePair.cpp:341] "
            "Small item cache is noop.\n"
            "I1005 18:03:25.501237 26069 Driver.cpp:80] "
            "Max concurrent inserts: 1000000\n"
        )
        cachelib_error = (
            "E1005 18:03:25.501335 26069 Driver.cpp:256] Reset Navy failed\n"
        )
        unrelated_info = (
            "I1005 18:03:25.501380 26069 OtherComponent.cpp:10] "
            "Unrelated information\n"
        )
        cases = (
            (
                "cachelib info",
                cachelib_params,
                cachelib_info,
                stdout + "Ignored known stderr:\n" + cachelib_info,
                "",
            ),
            ("no cachelib uri", {}, cachelib_info, stdout, cachelib_info),
            (
                "cachelib error",
                cachelib_params,
                cachelib_error,
                stdout,
                cachelib_error,
            ),
            (
                "unrelated info",
                cachelib_params,
                unrelated_info,
                stdout,
                unrelated_info,
            ),
        )

        for name, params, stderr, expected_stdout, expected_stderr in cases:
            with self.subTest(name=name):
                filtered_stdout, filtered_stderr = (
                    db_crashtest.sanitize_known_stderr(
                        stdout, stderr, False, params
                    )
                )

                self.assertEqual(expected_stdout, filtered_stdout)
                self.assertEqual(expected_stderr, filtered_stderr)

    def test_print_run_output_tolerates_read_executor_io_uring_init_failure(self):
        db_crashtest = self.load_db_crashtest()
        args = self.build_mode_args()
        finalized_params = {"db": self.test_tmpdir, "use_async_db_api": 1}
        stdout = "Crash-recovery verification passed :)\n"
        stderr = (
            "I0903 14:05:39.470695 286445 IoUringBackend.cpp:527] "
            "io_uring_queue_init_params(512,1024) failed errno = "
            '0:"Success" 0x7d2e06295280 retrying with capacity = 512\n'
            "E0903 14:05:39.470759 286445 IoUringBackend.cpp:537] "
            "io_uring_queue_init_params(512,512) failed ret = "
            '-12:"Unknown error -12" 0x7d2e06295280\n'
        )
        output = io.StringIO()

        with redirect_stdout(output):
            db_crashtest.print_run_output_and_exit_on_error(
                args, finalized_params, stdout, stderr
            )

        self.assertIn("Ignored known stderr", output.getvalue())
        self.assertIn(stderr, output.getvalue())

    def test_output_matches_no_space_catches_known_failure_strings(self):
        db_crashtest = self.load_db_crashtest()
        open_and_compact_stdout = (
            "Failed to run OpenAndCompact(/dev/shm/rocksdb_test/db): "
            "IO error: No space left on device: While appending to file: "
            "/dev/shm/rocksdb_test/db/tmp_output_1/019471.sst: "
            "No space left on device\n"
        )
        verification_stderr = (
            "Verification failed: SetOptions failed: IO error: Unable to "
            "persist options.: IO error: No space left on device: While "
            "appending to file: /dev/shm/rocksdb_test/db/OPTIONS-084168.dbtmp: "
            "No space left on device\n"
        )

        self.assertTrue(
            db_crashtest.output_matches_no_space(open_and_compact_stdout, "")
        )
        self.assertTrue(
            db_crashtest.output_matches_no_space("", verification_stderr)
        )
        self.assertFalse(
            db_crashtest.output_matches_no_space("", "Permission denied\n")
        )

    def test_file_type_suffix_preserves_compound_suffixes(self):
        db_crashtest = self.load_db_crashtest()

        self.assertEqual(".sst.trash", db_crashtest.file_type_suffix("000123.sst.trash"))
        self.assertEqual(
            ".sst", db_crashtest.file_type_suffix("tmp_output_1/019471.sst")
        )
        self.assertEqual(".old.1", db_crashtest.file_type_suffix("/tmp/LOG.old.1"))
        self.assertEqual("<no_ext>", db_crashtest.file_type_suffix("/tmp/CURRENT"))

    def test_finalize_sanitizes_incompatible_flags_for_multi_db(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "num_dbs": 3,
                "clear_column_family_one_in": 10,
                "test_multi_ops_txns": 1,
                "inplace_update_support": 0,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(0, finalized["clear_column_family_one_in"])
        self.assertEqual(0, finalized["test_multi_ops_txns"])

    def test_finalize_preserves_flags_for_single_db(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "num_dbs": 1,
                "clear_column_family_one_in": 10,
                "tolerate_non_injected_io_errors_for_remote_dbs": 0,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(10, finalized["clear_column_family_one_in"])
        self.assertEqual(0, finalized["tolerate_non_injected_io_errors_for_remote_dbs"])

    def test_finalize_shrinks_blocks_readahead_and_cache_together(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "auto_readahead_size": 1,
                "prefix_size": 7,
                "use_multiscan": 0,
            },
        )

        with mock.patch.object(
            db_crashtest.random, "choice", side_effect=lambda seq: seq[-1]
        ):
            finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(1024, finalized["block_size"])
        self.assertEqual(4096, finalized["readahead_size"])
        self.assertEqual(65536, finalized["cache_size"])
        self.assertEqual(0, finalized["use_write_buffer_manager"])

    def test_finalize_keeps_default_sizes_without_prefix_extractor(self):
        db_crashtest = self.load_db_crashtest()
        params = self.build_params(
            db_crashtest.default_params,
            {
                "auto_readahead_size": 1,
                "prefix_size": -1,
                "test_batches_snapshots": 0,
            },
        )

        with mock.patch.object(
            db_crashtest.random, "choice", side_effect=lambda seq: seq[-1]
        ):
            finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(
            db_crashtest.default_params["block_size"], finalized["block_size"]
        )

    def test_finalize_defaults_tolerate_non_injected_io_errors_for_remote_db(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = True
        params = self.build_params(db_crashtest.default_params)

        finalized = db_crashtest.finalize_and_sanitize(params)

        # Remote backends can return transient infrastructure IO errors that
        # are not RocksDB bugs, so remote runs tolerate them by default.
        self.assertEqual(1, finalized["tolerate_non_injected_io_errors_for_remote_dbs"])

    def test_finalize_tolerates_non_injected_io_errors_for_remote_db(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = True
        params = self.build_params(
            db_crashtest.default_params,
            {
                "enable_blob_direct_write": 1,
                "inplace_update_support": 0,
                "tolerate_non_injected_io_errors_for_remote_dbs": 1,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(0, finalized["enable_blob_direct_write"])
        # Remote DBs keep the caller-provided value; it is not overridden.
        self.assertEqual(1, finalized["tolerate_non_injected_io_errors_for_remote_dbs"])

    def test_finalize_disables_tolerate_non_injected_io_errors_for_local_db(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = False
        params = self.build_params(
            db_crashtest.default_params,
            {
                "tolerate_non_injected_io_errors_for_remote_dbs": 1,
            },
        )

        finalized = db_crashtest.finalize_and_sanitize(params)

        # Local DBs must never tolerate IO errors, even if requested, so genuine
        # local IO errors (e.g. io_uring failures) are not silently masked.
        self.assertEqual(0, finalized["tolerate_non_injected_io_errors_for_remote_dbs"])

    def test_build_out_of_space_diagnostics_summarizes_directory_suffixes(self):
        db_crashtest = self.load_db_crashtest()
        db_root = os.path.join(self.test_tmpdir, "rocksdb_crashtest_blackbox")
        remote_output_dir = os.path.join(db_root, "tmp_output_123")
        os.makedirs(remote_output_dir)

        files = {
            os.path.join(db_root, "CURRENT"): 7,
            os.path.join(db_root, "000001.sst.trash"): 3,
            os.path.join(remote_output_dir, "019471.sst"): 5,
        }
        for path, size in files.items():
            with open(path, "wb") as f:
                f.write(b"x" * size)

        diagnostics = db_crashtest.build_out_of_space_diagnostics(
            "",
            (
                "IO error: No space left on device: While appending to file: "
                f"{os.path.join(remote_output_dir, '019471.sst')}: "
                "No space left on device\n"
            ),
            [db_root],
            include_dev_shm=False,
        )

        self.assertIn("=== Out-of-space diagnostics ===", diagnostics)
        self.assertIn(f"Directory usage for {db_root}:", diagnostics)
        self.assertIn(".sst.trash files=1 bytes=3B", diagnostics)
        self.assertIn(".sst files=1 bytes=5B", diagnostics)
        self.assertIn("<no_ext> files=1 bytes=7B", diagnostics)
        self.assertIn(
            f"{remote_output_dir} subtree=5B local=5B local_files=1 local_dirs=0",
            diagnostics,
        )

    def test_liveness_params_keep_mixed_workload_and_enable_watchdog(self):
        db_crashtest = self.load_db_crashtest()

        # Liveness mode should inherit the normal mixed workload. The C++
        # watchdog tracks per-thread active operation type, so Python does not
        # need to force an all-write workload to keep the signal readable.
        params = db_crashtest.gen_cmd_params(self.build_mode_args())
        params["db"] = self.test_tmpdir
        finalized_params = db_crashtest.finalize_and_sanitize(params)

        self.assertEqual(db_crashtest.DEFAULT_LIVENESS_TIMEOUT_SEC, params["duration"])
        self.assertEqual(1, params["liveness_check_interval_sec"])
        self.assertEqual(300, params["liveness_no_progress_timeout_sec"])
        self.assertEqual(1, params["enable_thread_tracking"])
        self.assertEqual(1, params["progress_reports"])
        self.assertEqual(100000000, params["ops_per_thread"])
        for fault_param in [
            "error_recovery_with_no_fault_injection",
            "exclude_wal_from_write_fault_injection",
            "file_scope_wal_write_faults",
            "metadata_read_fault_one_in",
            "metadata_write_fault_one_in",
            "open_metadata_read_fault_one_in",
            "open_metadata_write_fault_one_in",
            "open_read_fault_one_in",
            "open_write_fault_one_in",
            "read_fault_one_in",
            "secondary_cache_fault_one_in",
            "sync_fault_injection",
            "write_fault_one_in",
        ]:
            self.assertEqual(0, finalized_params[fault_param])
        self.assertIn(
            finalized_params["abort_and_resume_compactions_one_in"],
            [0, 1000, 10000],
        )
        self.assertEqual(db_crashtest.default_params["readpercent"], params["readpercent"])
        self.assertEqual(
            db_crashtest.default_params["prefixpercent"], params["prefixpercent"]
        )
        self.assertEqual(
            db_crashtest.default_params["writepercent"], params["writepercent"]
        )
        self.assertGreaterEqual(params["writepercent"], 20)
        self.assertEqual(db_crashtest.default_params["delpercent"], params["delpercent"])
        self.assertEqual(
            db_crashtest.default_params["delrangepercent"], params["delrangepercent"]
        )
        self.assertEqual(db_crashtest.default_params["iterpercent"], params["iterpercent"])

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(read_fault_one_in=32, sync_fault_injection=1)
        )
        self.assertEqual(0, params["read_fault_one_in"])
        self.assertEqual(0, params["sync_fault_injection"])

    def test_liveness_command_passes_watchdog_flags_not_wrapper_duration(self):
        db_crashtest = self.load_db_crashtest()
        check_interval_sec = 2
        no_progress_timeout_sec = 7
        wrapper_duration_sec = 17
        args = self.build_mode_args(
            duration=wrapper_duration_sec,
            liveness_check_interval_sec=check_interval_sec,
            liveness_no_progress_timeout_sec=no_progress_timeout_sec,
        )
        params = db_crashtest.gen_cmd_params(args)
        params["db"] = self.test_tmpdir

        # The Python wrapper owns duration; db_stress only needs the watchdog
        # interval and no-progress timeout flags.
        cmd, _ = db_crashtest.gen_cmd(params, [])
        cmd_flags = {}
        for arg in cmd:
            if arg.startswith("--") and "=" in arg:
                key, value = arg[2:].split("=", 1)
                cmd_flags[key] = value

        self.assertEqual(
            str(check_interval_sec), cmd_flags["liveness_check_interval_sec"]
        )
        self.assertEqual(
            str(no_progress_timeout_sec),
            cmd_flags["liveness_no_progress_timeout_sec"],
        )
        self.assertNotIn("duration", cmd_flags)

    def test_liveness_timeout_zero_uses_default_duration(self):
        db_crashtest = self.load_db_crashtest()

        # A zero/None duration still needs a finite wrapper runtime.
        self.assertEqual(
            db_crashtest.DEFAULT_LIVENESS_TIMEOUT_SEC,
            db_crashtest.liveness_timeout({"duration": 0}),
        )
        self.assertEqual(
            db_crashtest.DEFAULT_LIVENESS_TIMEOUT_SEC,
            db_crashtest.liveness_timeout({"duration": None}),
        )
        self.assertEqual(30, db_crashtest.liveness_timeout({"duration": 30}))

    def test_liveness_remote_db_uses_longer_timeouts(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = True

        params = db_crashtest.gen_cmd_params(self.build_mode_args())

        self.assertEqual(
            db_crashtest.DEFAULT_LIVENESS_TIMEOUT_SEC
            * db_crashtest.REMOTE_DB_LIVENESS_TIMEOUT_MULTIPLIER,
            params["duration"],
        )
        self.assertEqual(
            db_crashtest.DEFAULT_LIVENESS_NO_PROGRESS_TIMEOUT_SEC
            * db_crashtest.REMOTE_DB_LIVENESS_TIMEOUT_MULTIPLIER,
            params["liveness_no_progress_timeout_sec"],
        )
        self.assertEqual(
            params["duration"], db_crashtest.liveness_timeout({"duration": 0})
        )

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(duration=17, liveness_no_progress_timeout_sec=7)
        )

        self.assertEqual(17, params["duration"])
        self.assertEqual(7, params["liveness_no_progress_timeout_sec"])

    def test_liveness_remote_db_limits_periodic_compaction(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = True

        params = db_crashtest.gen_cmd_params(self.build_mode_args())
        self.assertEqual(
            {0, 1800},
            {params["periodic_compaction_seconds"]() for _ in range(100)},
        )
        self.assertEqual("", params["daily_offpeak_time_utc"])

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(
                periodic_compaction_seconds=1, daily_offpeak_time_utc="04:00-08:00"
            )
        )
        self.assertEqual(1, params["periodic_compaction_seconds"])
        self.assertEqual("04:00-08:00", params["daily_offpeak_time_utc"])

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(periodic_compaction_seconds=1800)
        )
        self.assertEqual(1800, params["periodic_compaction_seconds"])
        self.assertEqual("", params["daily_offpeak_time_utc"])

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(daily_offpeak_time_utc="04:00-08:00")
        )
        self.assertEqual("04:00-08:00", params["daily_offpeak_time_utc"])

        db_crashtest.is_remote_db = False
        params = db_crashtest.gen_cmd_params(self.build_mode_args())
        for key in ["periodic_compaction_seconds", "daily_offpeak_time_utc"]:
            self.assertIs(db_crashtest.default_params[key], params[key])

    def test_liveness_remote_db_runs_one_db(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.is_remote_db = True
        across_dbs = db_crashtest._WBM_FLUSH_LARGEST_ACROSS_DBS

        for _ in range(100):
            params = db_crashtest.gen_cmd_params(self.build_mode_args())
            self.assertIn(params["wbm_flush_policy"], (0, 1))
            self.assertEqual(1, params["num_dbs"])

        params = db_crashtest.gen_cmd_params(
            self.build_mode_args(wbm_flush_policy=across_dbs)
        )
        self.assertEqual(across_dbs, params["wbm_flush_policy"])
        self.assertEqual(2, params["num_dbs"])

        db_crashtest.is_remote_db = False
        self.assertIn(
            across_dbs,
            {
                db_crashtest.gen_cmd_params(self.build_mode_args())["wbm_flush_policy"]
                for _ in range(100)
            },
        )

    def test_liveness_wrapper_timeout_is_successful_end_of_run(self):
        db_crashtest = self.load_db_crashtest()
        execute_calls = []
        cleanups = []

        def fake_execute_cmd(cmd, timeout=None, timeout_pstack=False, expected_to_timeout=True):
            execute_calls.append((cmd, timeout, timeout_pstack, expected_to_timeout))
            return (
                True,
                -15,
                "Received signal 15 (Terminated)\n",
                "",
                123,
            )

        db_crashtest.execute_cmd = fake_execute_cmd
        db_crashtest.print_fault_injection_log = lambda pid: None
        db_crashtest.cleanup_after_success = (
            lambda finalized_params, unknown_args: cleanups.append(
                finalized_params["db"]
            )
        )

        db_crashtest.liveness_main(self.build_mode_args(duration=17), [])

        self.assertEqual(1, len(execute_calls))
        self.assertEqual(17, execute_calls[0][1])
        self.assertFalse(execute_calls[0][2])
        self.assertFalse(execute_calls[0][3])
        self.assertIn("--expected_values_dir=", execute_calls[0][0])
        self.assertEqual(1, len(cleanups))

    def test_remote_liveness_uses_local_expected_values_dir(self):
        db_crashtest = self.load_db_crashtest()
        os.environ[_TEST_DIR_ENV_VAR] = "/dev_test/rocksdb_crash_test/job123"
        db_crashtest.is_remote_db = True
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)
        execute_calls = []

        def fake_execute_cmd(
            cmd, timeout=None, timeout_pstack=False, expected_to_timeout=True
        ):
            execute_calls.append(cmd)
            return (
                True,
                -15,
                "Received signal 15 (Terminated)\n",
                "",
                123,
            )

        def expected_values_dir_from(cmd):
            values = [
                arg.split("=", 1)[1]
                for arg in cmd
                if arg.startswith("--expected_values_dir=")
            ]
            self.assertEqual(1, len(values))
            return values[0]

        db_crashtest.execute_cmd = fake_execute_cmd
        db_crashtest.print_fault_injection_log = lambda pid: None
        db_crashtest.cleanup_after_success = lambda finalized_params, unknown_args: None

        db_crashtest.liveness_main(self.build_mode_args(duration=17), [])

        self.assertEqual(1, len(execute_calls))
        expected_values_dir = expected_values_dir_from(execute_calls[0])
        self.assertTrue(expected_values_dir)
        self.assertEqual(
            os.path.realpath(tempfile.gettempdir()),
            os.path.dirname(os.path.realpath(expected_values_dir)),
        )
        self.assertTrue(os.path.isdir(expected_values_dir))

        explicit_dir = os.path.join(self.test_tmpdir, "explicit_expected")
        db_crashtest.get_ev_parent_dir = lambda: self.fail(
            "explicit expected_values_dir should not allocate a default"
        )
        db_crashtest.liveness_main(
            self.build_mode_args(duration=17, expected_values_dir=explicit_dir), []
        )

        self.assertEqual(2, len(execute_calls))
        self.assertEqual(explicit_dir, expected_values_dir_from(execute_calls[1]))
        self.assertTrue(os.path.isdir(explicit_dir))

    def test_remote_uri_forms_are_normalized_for_workload_and_cleanup(self):
        os.environ[_TEST_DIR_ENV_VAR] = "/dev_test/rocksdb_crash_test/job123"
        uri = "remote://example/db"

        for flag in ("--env_uri", "--fs_uri"):
            for form in ("equals", "spaced"):
                with self.subTest(flag=flag, form=form):
                    remote_args = (
                        [flag + "=" + uri] if form == "equals" else [flag, uri]
                    )
                    db_crashtest = self.load_db_crashtest(
                        [
                            "liveness",
                            "--duration=17",
                            "--stress_cmd=/bin/db_stress",
                        ]
                        + remote_args
                    )
                    self.register_expected_values_dir_cleanup(db_crashtest)
                    workload_calls, cleanup_calls = self.run_main_with_fake_db_stress(
                        db_crashtest
                    )

                    normalized_arg = flag + "=" + uri
                    self.assertTrue(db_crashtest.is_remote_db)
                    self.assertEqual(1, db_crashtest.remain_args.count(normalized_arg))
                    self.assertEqual(1, len(workload_calls))
                    self.assertEqual(1, workload_calls[0].count(normalized_arg))
                    self.assertNotIn(flag, workload_calls[0])
                    self.assertEqual(1, len(cleanup_calls))
                    self.assertEqual(1, cleanup_calls[0].count(normalized_arg))
                    self.assertNotIn(flag, cleanup_calls[0])
                    expected_values_dirs = [
                        arg.split("=", 1)[1]
                        for arg in workload_calls[0]
                        if arg.startswith("--expected_values_dir=")
                    ]
                    self.assertEqual(1, len(expected_values_dirs))
                    self.assertTrue(expected_values_dirs[0])
                    self.assertEqual(
                        os.path.realpath(tempfile.gettempdir()),
                        os.path.dirname(os.path.realpath(expected_values_dirs[0])),
                    )

    def test_remote_uri_missing_value_does_not_consume_following_option(self):
        db_crashtest = self.load_db_crashtest()

        for flag in ("--env_uri", "--fs_uri"):
            for following_option in ("-x", "--duration=17"):
                with self.subTest(flag=flag, following_option=following_option):
                    args = [flag, following_option]
                    self.assertEqual(
                        args,
                        db_crashtest.normalize_remote_db_args(args),
                    )
                    self.assertFalse(db_crashtest.remote_db_enabled(args))

    def test_remote_uri_last_value_wins_and_cleanup_preserves_order(self):
        cases = (
            (["--env_uri=first", "--env_uri="], False),
            (["--env_uri=", "--env_uri=last"], True),
            (["--env_uri=first", "--fs_uri="], True),
            (["--env_uri=", "--fs_uri="], False),
        )

        for remote_args, expected_remote in cases:
            with self.subTest(remote_args=remote_args):
                db_crashtest = self.load_db_crashtest(
                    ["liveness"] + remote_args
                )
                db_crashtest.stress_cmd = "/bin/db_stress"

                self.assertEqual(expected_remote, db_crashtest.is_remote_db)
                self.assertEqual(remote_args, db_crashtest.remain_args[1:])
                with mock.patch.object(
                    db_crashtest.subprocess,
                    "call",
                    return_value=0,
                ) as cleanup_call:
                    db_crashtest.cleanup_after_success(
                        {"db": "/remote/db"}, db_crashtest.remain_args[1:]
                    )
                self.assertEqual(remote_args, cleanup_call.call_args.args[0][3:-2])

    def test_cleanup_creates_env_with_workload_db_stress_args(self):
        # Besides --env_uri / --fs_uri, a build can register db_stress flags
        # that configure the Env or FileSystem created from the URI, such as
        # the tenant of a remote storage plugin. The cleanup must pass them
        # too, so that it destroys the DB through the same Env that created it.
        os.environ[_TEST_DIR_ENV_VAR] = "/dev_test/rocksdb_crash_test/job123"
        stress_args = [
            "--env_uri=remote://example",
            "--remote_env_tenant=tenant1",
            "--logtostderr=false",
        ]
        db_crashtest = self.load_db_crashtest(
            ["liveness", "--duration=17", "--stress_cmd=/bin/db_stress"]
            + stress_args
        )
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)

        workload_calls, cleanup_calls = self.run_main_with_fake_db_stress(
            db_crashtest
        )

        self.assertEqual(1, len(workload_calls))
        workload = workload_calls[0]
        self.assertEqual(
            stress_args + ["--test_cf_lifecycle=0", "--destroy_db_and_exit=0"],
            workload[-5:],
        )
        db_args = [arg for arg in workload if arg.startswith(("--db=", "--num_dbs="))]
        self.assertEqual(2, len(db_args))
        self.assertEqual(
            [
                ["/bin/db_stress"]
                + db_args
                + stress_args
                + ["--test_cf_lifecycle=0", "--destroy_db_and_exit=1"]
            ],
            cleanup_calls,
        )

    def test_cleanup_parses_passed_through_args_like_workload(self):
        # Passed-through arguments can set db_stress flags in many ways that
        # gflags accepts: "-" for "_" in a name, a "no" prefix, a string flag
        # without "=value" taking the next argument, a "--" that ends the
        # flags, and --flagfile, --fromenv or --tryfromenv. Whatever they set,
        # the workload must not destroy the DB, the cleanup must, and both must
        # select the same Env and DB.
        string_flags = {"secondaries_base", "env_uri", "remote_env_tenant", "db"}
        destroying_file = os.path.join(self.test_tmpdir, "destroying_flags")
        with open(destroying_file, "w") as f:
            f.write("--destroy_db_and_exit=true\n--env_uri=remote://file\n")
        keeping_file = os.path.join(self.test_tmpdir, "keeping_flags")
        with open(keeping_file, "w") as f:
            f.write("--nodestroy-db-and-exit\n-db=/file/db\n")
        cases = (
            ["--env_uri=remote://a", "--remote_env_tenant=t1"],
            ["--env_uri=remote://a", "--remote_env_tenant=t1", "--secondaries_base"],
            ["--env_uri=remote://a", "--", "--env_uri=remote://b", "not_a_flag"],
            [
                "--env_uri=remote://a",
                "--secondaries_base",
                "--",
                "--env_uri=remote://b",
                "-db=/other/db",
            ],
            ["--env_uri=remote://a", "-db=/other/db", "-num_dbs=3"],
            ["--destroy-db-and-exit", "--env_uri=remote://a"],
            ["--nodestroy_db_and_exit"],
            ["-destroy_db_and_exit=0"],
            ["--flagfile=" + destroying_file],
            ["--flagfile", keeping_file],
            ["--fromenv=destroy_db_and_exit"],
            ["--tryfromenv=destroy_db_and_exit,env_uri"],
        )

        for stress_args in cases:
            db_crashtest = self.load_db_crashtest(
                ["liveness", "--duration=17", "--stress_cmd=/bin/db_stress"]
                + stress_args
            )
            self.register_expected_values_dir_cleanup(db_crashtest)
            self.register_diagnostics_dir_cleanup(db_crashtest)
            workload_calls, cleanup_calls = self.run_main_with_fake_db_stress(
                db_crashtest
            )
            self.assertEqual(1, len(workload_calls))
            self.assertEqual(1, len(cleanup_calls))

            for destroy_env in ("true", "false"):
                with self.subTest(stress_args=stress_args, destroy_env=destroy_env):
                    environ = {
                        "FLAGS_destroy_db_and_exit": destroy_env,
                        "FLAGS_env_uri": "remote://environment",
                    }
                    workload = gflags_values(workload_calls[0], string_flags, environ)
                    cleanup = gflags_values(cleanup_calls[0], string_flags, environ)
                    for flags, destroys in ((workload, False), (cleanup, True)):
                        self.assertEqual(
                            destroys,
                            gflags_bool(flags.get("destroy_db_and_exit", "false")),
                        )
                    for name in ("env_uri", "remote_env_tenant", "db", "num_dbs"):
                        self.assertEqual(workload.get(name), cleanup.get(name), name)

    def test_whitebox_skips_cleanup_when_no_db_stress_command_runs(self):
        # With a duration that ends before the first iteration, whitebox runs
        # no workload command, so it has no DB to clean up.
        db_crashtest = self.load_db_crashtest(
            [
                "--simple",
                "whitebox",
                "--duration=0",
                "--stress_cmd=/bin/db_stress",
                "--verbose=false",
            ]
        )
        self.register_expected_values_dir_cleanup(db_crashtest)
        self.register_diagnostics_dir_cleanup(db_crashtest)

        workload_calls, cleanup_calls = self.run_main_with_fake_db_stress(
            db_crashtest
        )

        self.assertEqual([], workload_calls)
        self.assertEqual([], cleanup_calls)

    def test_cleanup_command_is_printed_as_run(self):
        db_crashtest = self.load_db_crashtest()
        db_crashtest.stress_cmd = "/bin/db_stress"
        output = io.StringIO()

        with mock.patch.object(
            db_crashtest.subprocess, "call", return_value=0
        ) as cleanup_call, redirect_stdout(output):
            db_crashtest.cleanup_after_success(
                {"db": "/remote/db"}, ["--remote_env_options=a b"]
            )

        printed = output.getvalue().split("Running DB cleanup command - ", 1)[1]
        self.assertEqual(cleanup_call.call_args.args[0], shlex.split(printed))

    def test_liveness_can_target_transaction_lock_manager(self):
        db_crashtest = self.load_db_crashtest()

        # Transaction mode remains composable with liveness mode, which lets
        # the same watchdog cover point-lock-manager deadlocks/livelocks.
        params = db_crashtest.gen_cmd_params(self.build_mode_args(txn=True))

        self.assertEqual(1, params["use_txn"])
        self.assertEqual(0, params["use_optimistic_txn"])
        self.assertIn("use_per_key_point_lock_mgr", params)
        self.assertEqual(0, params.get("kill_random_test", 0))
        self.assertGreater(params["liveness_no_progress_timeout_sec"], 0)

    # Goal: verify db_crashtest decodes the headerless streaming binary fault
    # injection log format used on crash paths while keeping stdout concise.
    # The test writes a raw .bin file with two complete entries plus a
    # truncated tail, then checks the decoded text artifact and the summary
    # line printed to stdout.
    def test_print_fault_injection_log_decodes_streaming_raw_trace(self):
        db_crashtest = self.load_db_crashtest()
        fault_parser = self.load_fault_injection_log_parser()
        pid = 5151
        log_dir = os.path.join(self.test_tmpdir, "fault_injection_logs")
        os.makedirs(log_dir)
        raw_log = os.path.join(log_dir, f"fault_injection_{pid}_1.bin")
        decoded_log = raw_log + ".txt"

        entry0 = fault_parser.ENTRY_STRUCT.pack(
            123456789,
            17,
            7,
            4,
            0,
            0,
            b"abcd".ljust(48, b"\0"),
            fault_parser.DETAIL_KIND_OFFSET_SIZE_AND_HEAD,
            4,
            1,
            0,
            b"Append\0".ljust(32, b"\0"),
            b"/tmp/000001.log\0".ljust(72, b"\0"),
            b"injected write error\0".ljust(56, b"\0"),
        )
        entry1 = fault_parser.ENTRY_STRUCT.pack(
            123456790,
            23,
            0,
            6,
            0,
            0,
            b"/tmp/b".ljust(48, b"\0"),
            fault_parser.DETAIL_KIND_TWO_FILES,
            6,
            0,
            1,
            b"Rename\0".ljust(32, b"\0"),
            b"/tmp/a\0".ljust(72, b"\0"),
            b"injected metadata read error\0".ljust(56, b"\0"),
        )
        with open(raw_log, "wb") as f:
            f.write(entry0)
            f.write(entry1)
            f.write(b"tail")

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            db_crashtest.print_fault_injection_log(pid)

        self.assertTrue(os.path.exists(decoded_log))
        with open(decoded_log) as f:
            decoded_text = f.read()

        self.assertIn(
            'Append("/tmp/000001.log", offset=7, size=4, head=[61 62 63 64])',
            decoded_text,
        )
        self.assertIn("IO error: injected write error [retryable]", decoded_text)
        self.assertIn(
            'Rename("/tmp/a", "/tmp/b") -> IO error: injected metadata read error [data_loss]',
            decoded_text,
        )
        self.assertIn("max=unbounded", decoded_text)
        self.assertIn(
            "Fault injection log saved: raw=%s decoded=%s entries=2"
            % (raw_log, decoded_log),
            stdout.getvalue(),
        )

    # Goal: verify fault-injection logs do not follow a remote TEST_TMPDIR.
    # The test marks the DB as remote, points TEST_TMPDIR at a remote-looking
    # path, and checks db_crashtest uses the same local staging root as
    # db_stress.
    def test_fault_injection_log_dir_uses_local_tmp_for_remote_db(self):
        db_crashtest = self.load_db_crashtest()
        os.environ[_TEST_DIR_ENV_VAR] = "/dev_test/rocksdb_crash_test/job123"
        db_crashtest.is_remote_db = True

        self.assertEqual(
            os.path.join("/tmp", "fault_injection_logs"),
            db_crashtest._fault_injection_log_dir(),
        )


if __name__ == "__main__":
    unittest.main()
