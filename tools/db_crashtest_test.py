#!/usr/bin/env python3
#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the COPYING file in the root directory)
#  and the Apache 2.0 License (found in the LICENSE.Apache file in the root directory).

import importlib.util
import itertools
import io
import os
import random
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

    # Parameters that the merge entity tests fix, because they are random picks
    # that conflict with the transaction overrides the tests add later:
    # inplace_update_support=1 rejects use_txn, and the file-scoped WAL profile
    # turns transactions off.
    MERGE_ENTITY_FIXED_PARAMS = {
        "test_best_efforts_recovery": 0,
        "enable_blob_direct_write": 0,
        "inplace_update_support": 0,
        "file_scope_wal_write_faults": 0,
    }

    def merge_entity_base(self, db_crashtest):
        base = dict(db_crashtest.default_params)
        base.update(self.MERGE_ENTITY_FIXED_PARAMS)
        base["use_merge_entity"] = 1
        return base

    def test_merge_entity_series_uses_its_put_entity_one_in(self):
        # A series that keeps use_merge_entity=1 writes entity operands only
        # for wide-column value bases, so it switches to its own
        # use_put_entity_one_in pick (1 or 2), or 1 with the large key space.
        # The result is the same on every call, as the repeated db_stress runs
        # of one series need.
        db_crashtest = self.load_db_crashtest()
        base = self.merge_entity_base(db_crashtest)
        for max_key, expected in (
            (100000, db_crashtest._merge_entity_put_entity_one_in),
            (25000000, 1),
        ):
            for put_entity_one_in in (1, 5, 10):
                with self.subTest(
                    max_key=max_key, put_entity_one_in=put_entity_one_in
                ):
                    for seed in range(4):
                        db_crashtest.random.seed(seed)
                        params = self.build_params(
                            base,
                            {
                                "max_key": max_key,
                                "use_put_entity_one_in": put_entity_one_in,
                            },
                        )
                        finalized = db_crashtest.finalize_and_sanitize(params)
                        self.assertEqual(1, finalized["use_merge_entity"])
                        self.assertEqual(
                            expected, finalized["use_put_entity_one_in"]
                        )

    def test_merge_entity_choice_stable_across_runs(self):
        # The runs of one series call finalize_and_sanitize() again on the
        # same gen_cmd_params() output, and each run draws the lambdas again.
        # use_merge_entity and use_put_entity_one_in must stay the same, or a
        # later run cannot read the entity operands of an earlier run.
        # gen_cmd_params() picks the random profiles (blob, blob direct write,
        # file-scoped WAL) once per series, so the seeds below vary them.
        db_crashtest = self.load_db_crashtest()
        series_with_feature = 0
        for test_type, max_key, seed in itertools.product(
            ("blackbox", "whitebox"), (100000, 25000000), range(10)
        ):
            with self.subTest(test_type=test_type, max_key=max_key, seed=seed):
                db_crashtest.random.seed(seed)
                params = db_crashtest.gen_cmd_params(
                    self.build_mode_args(test_type)
                )
                # use_put_entity_one_in is picked once per process and is 0
                # in most processes, which turns the feature off, so fix it.
                params.update(
                    {
                        "use_merge_entity": 1,
                        "use_put_entity_one_in": 5,
                        "max_key": max_key,
                        "db": self.test_tmpdir,
                    }
                )
                seen = set()
                for run in range(10):
                    db_crashtest.random.seed(seed * 100 + run)
                    finalized = db_crashtest.finalize_and_sanitize(params)
                    seen.add(
                        (
                            finalized["use_merge_entity"],
                            finalized["use_put_entity_one_in"],
                        )
                    )
                self.assertEqual(1, len(seen), seen)
                series_with_feature += next(iter(seen))[0]
        # Most series keep the feature, so the check above is not vacuous.
        self.assertGreater(series_with_feature, 20)

    def test_merge_entity_keeps_put_entity_one_in_without_the_feature(self):
        # Series without entity merge operands keep use_put_entity_one_in:
        # the flag is off, wide-column mode is off, or a fixed parameter rules
        # entity merge operands out.
        db_crashtest = self.load_db_crashtest()
        base = self.merge_entity_base(db_crashtest)
        cases = [
            ({"use_merge_entity": 0, "use_put_entity_one_in": 5}, 5),
            ({"use_put_entity_one_in": 0}, 0),
            ({"use_put_entity_one_in": 5, "ttl": 100}, 5),
            ({"use_put_entity_one_in": 5, "test_cf_lifecycle": 1}, 5),
        ]
        for overrides, expected in cases:
            with self.subTest(overrides=overrides):
                params = self.build_params(base, overrides)
                finalized = db_crashtest.finalize_and_sanitize(params)
                self.assertEqual(0, finalized["use_merge_entity"])
                self.assertEqual(expected, finalized["use_put_entity_one_in"])

    def test_merge_entity_blockers(self):
        # Each fixed parameter that rules entity merge operands out has its own
        # reason, and finalize_and_sanitize() turns the feature off for it.
        db_crashtest = self.load_db_crashtest()
        base = self.merge_entity_base(db_crashtest)
        base["use_put_entity_one_in"] = 1
        self.assertIsNone(db_crashtest.merge_entity_blocker(base))
        cases = [
            (
                {
                    "user_timestamp_size": 8,
                    "persist_user_defined_timestamps": 1,
                },
                "user_timestamp_size",
            ),
            ({"test_multi_ops_txns": 1}, "test_multi_ops_txns"),
            ({"use_txn": 1, "txn_write_policy": 1}, "txn_write_policy"),
            ({"use_txn": 1, "txn_write_policy": 2}, "txn_write_policy"),
            (
                {"use_txn": 1, "commit_bypass_memtable_one_in": 10},
                "commit_bypass_memtable_one_in",
            ),
            ({"ttl": 100}, "ttl"),
            ({"use_blob_db": 1}, "use_blob_db"),
            ({"test_cf_lifecycle": 1}, "test_cf_lifecycle"),
        ]
        for overrides, reason in cases:
            with self.subTest(overrides=overrides):
                params = self.build_params(base, overrides)
                self.assertIn(reason, db_crashtest.merge_entity_blocker(params))
                finalized = db_crashtest.finalize_and_sanitize(params)
                self.assertEqual(0, finalized["use_merge_entity"])
        # Optimistic transactions do not rule the feature out.
        params = self.build_params(
            base, {"use_txn": 1, "use_optimistic_txn": 1, "txn_write_policy": 1}
        )
        self.assertIsNone(db_crashtest.merge_entity_blocker(params))

    def merge_entity_cmd_params(self, db_crashtest, **kwargs):
        # Returns gen_cmd_params() output for a blackbox series with the given
        # command line flags, with the parameters these tests need fixed.
        params = db_crashtest.gen_cmd_params(
            self.build_mode_args("blackbox", **kwargs)
        )
        params.update(self.MERGE_ENTITY_FIXED_PARAMS)
        params.update({"db": self.test_tmpdir, "wbm_flush_policy": 0})
        return params

    def test_merge_entity_explicit_flag_dropped_with_message(self):
        # An explicit --use_merge_entity=1 that a blocker turns off prints a
        # message that names the blocker. A series that only picked the
        # feature at random turns it off without a message.
        db_crashtest = self.load_db_crashtest()
        # Earlier rules set use_put_entity_one_in to 0 for WritePrepared and
        # commit bypass transactions; the message still names the
        # transaction condition.
        cases = [
            ({"ttl": 100}, "because of ttl"),
            ({"use_txn": 1, "txn_write_policy": 1}, "txn_write_policy"),
            (
                {"use_txn": 1, "commit_bypass_memtable_one_in": 10},
                "commit_bypass_memtable_one_in",
            ),
        ]
        for overrides, reason in cases:
            with self.subTest(overrides=overrides):
                params = self.merge_entity_cmd_params(
                    db_crashtest, use_merge_entity=1
                )
                params.update({"use_put_entity_one_in": 1})
                params.update(overrides)
                output = io.StringIO()
                with redirect_stdout(output):
                    finalized = db_crashtest.finalize_and_sanitize(params)
                self.assertEqual(0, finalized["use_merge_entity"])
                self.assertIn(
                    "WARNING: --use_merge_entity=1 is turned off",
                    output.getvalue(),
                )
                self.assertIn(reason, output.getvalue())
        params = self.merge_entity_cmd_params(db_crashtest)
        params.update(
            {"use_merge_entity": 1, "use_put_entity_one_in": 1, "ttl": 100}
        )
        output = io.StringIO()
        with redirect_stdout(output):
            finalized = db_crashtest.finalize_and_sanitize(params)
        self.assertEqual(0, finalized["use_merge_entity"])
        self.assertNotIn("use_merge_entity", output.getvalue())

    def test_merge_entity_command_line_flags(self):
        db_crashtest = self.load_db_crashtest()
        # --use_merge_entity=1 on the command line turns wide-column mode on
        # instead of being silently undone.
        params = self.merge_entity_cmd_params(
            db_crashtest, use_merge_entity=1
        )
        params["use_put_entity_one_in"] = 0
        finalized = db_crashtest.finalize_and_sanitize(params)
        self.assertEqual(1, finalized["use_merge_entity"])
        self.assertEqual(
            db_crashtest.merge_entity_put_entity_one_in(params),
            finalized["use_put_entity_one_in"],
        )
        # An explicit use_put_entity_one_in is kept.
        params = self.merge_entity_cmd_params(
            db_crashtest, use_merge_entity=1, use_put_entity_one_in=5
        )
        finalized = db_crashtest.finalize_and_sanitize(params)
        self.assertEqual(1, finalized["use_merge_entity"])
        self.assertEqual(5, finalized["use_put_entity_one_in"])
        # Each gen_cmd_params() call starts from an empty set of command line
        # parameters.
        db_crashtest.gen_cmd_params(self.build_mode_args("blackbox"))
        self.assertNotIn(
            "use_merge_entity", db_crashtest._params_from_command_line
        )
        self.assertNotIn(
            "use_put_entity_one_in", db_crashtest._params_from_command_line
        )

    def test_merge_entity_picks_are_reproducible(self):
        # The same initial seed gives the same picks, and the put_entity pick
        # is 1 or 2.
        seed_args = ["--initial_random_seed_override=12345"]
        first = self.load_db_crashtest(seed_args)
        second = self.load_db_crashtest(seed_args)
        self.assertEqual(first._use_merge_entity, second._use_merge_entity)
        self.assertEqual(
            first._merge_entity_put_entity_one_in,
            second._merge_entity_put_entity_one_in,
        )
        self.assertIn(first._merge_entity_put_entity_one_in, (1, 2))

    def test_merge_entity_flag_passed_only_when_set(self):
        # An older db_stress binary does not know --use_merge_entity, so the
        # command carries it only when it is set.
        db_crashtest = self.load_db_crashtest()
        self.register_expected_values_dir_cleanup(db_crashtest)
        base = self.merge_entity_base(db_crashtest)
        for use_merge_entity in (0, 1):
            with self.subTest(use_merge_entity=use_merge_entity):
                params = self.build_params(
                    base,
                    {
                        "use_merge_entity": use_merge_entity,
                        "use_put_entity_one_in": 1,
                    },
                )
                command, _ = db_crashtest.gen_cmd(params, [])
                has_flag = any(
                    arg.startswith("--use_merge_entity=") for arg in command
                )
                self.assertEqual(bool(use_merge_entity), has_flag)

    def test_rejected_merge_entity(self):
        # The flag is dropped when the merge operator accepts entity merge
        # operands and in the modes where db_stress rejects it, and an older
        # db_stress binary does not get it when it is 0.
        db_crashtest = self.load_db_crashtest()
        self.register_expected_values_dir_cleanup(db_crashtest)
        base = self.merge_entity_base(db_crashtest)
        base.update({"use_merge_entity": 0, "rejected_merge_entity_one_in": 20})
        for overrides, expected in (
            ({}, 20),
            ({"rejected_merge_entity_one_in": 0}, 0),
            ({"use_merge_entity": 1, "use_put_entity_one_in": 1}, 0),
            ({"use_txn": 1, "txn_write_policy": 0}, 20),
            (
                {
                    "use_txn": 1,
                    "txn_write_policy": 0,
                    "commit_bypass_memtable_one_in": 10,
                },
                20,
            ),
            ({"use_txn": 1, "txn_write_policy": 1}, 0),
            ({"use_txn": 1, "txn_write_policy": 2}, 0),
            ({"use_txn": 1, "use_optimistic_txn": 1, "txn_write_policy": 0}, 20),
            (
                {"user_timestamp_size": 8, "persist_user_defined_timestamps": 1},
                0,
            ),
            ({"ttl": 100}, 0),
            ({"read_only": 1}, 0),
        ):
            with self.subTest(overrides=overrides):
                command, _ = db_crashtest.gen_cmd(
                    self.build_params(base, overrides), []
                )
                flags = [
                    arg
                    for arg in command
                    if arg.startswith("--rejected_merge_entity_one_in=")
                ]
                self.assertEqual(
                    ["--rejected_merge_entity_one_in=%d" % expected]
                    if expected
                    else [],
                    flags,
                )

    def parse_command_line(self, db_crashtest):
        # Runs the real parser in main() on the arguments that the module was
        # loaded with. The blackbox driver is replaced, so nothing runs.
        # Returns the (args, unknown_args) that main() passes to the driver.
        with mock.patch.object(db_crashtest, "blackbox_crash_main") as driver:
            db_crashtest.main()
        driver.assert_called_once()
        return driver.call_args.args

    def merge_entity_finalize_from_command_line(self, db_crashtest, overrides):
        # Builds the series parameters from the parsed command line, applies
        # `overrides` as if the series had picked them, and finalizes one run.
        args, unknown_args = self.parse_command_line(db_crashtest)
        params = db_crashtest.gen_cmd_params(args, unknown_args)
        params.update(self.MERGE_ENTITY_FIXED_PARAMS)
        params.update({"db": self.test_tmpdir, "wbm_flush_policy": 0})
        params.update(overrides)
        return db_crashtest.finalize_and_sanitize(params)

    def test_merge_entity_seeded_picks(self):
        # Fixed initial seeds that together cover both picks of each random
        # choice: seed 1 picks the feature with use_put_entity_one_in=1, seed
        # 10 picks it with 2, and seed 2 does not pick it. Each series is
        # built through the real parser and finalized, and it keeps
        # use_put_entity_one_in=5 without the feature.
        for seed, use_merge_entity, put_entity_one_in in (
            (1, 1, 1),
            (10, 1, 2),
            (2, 0, 5),
        ):
            with self.subTest(seed=seed):
                db_crashtest = self.load_db_crashtest(
                    [
                        f"--initial_random_seed_override={seed}",
                        "blackbox",
                        "--max_key=100000",
                    ]
                )
                # The seeds were chosen for these picks. If the way the picks
                # are drawn changes, choose new seeds.
                self.assertEqual(use_merge_entity, db_crashtest._use_merge_entity)
                if use_merge_entity:
                    self.assertEqual(
                        put_entity_one_in,
                        db_crashtest._merge_entity_put_entity_one_in,
                    )
                finalized = self.merge_entity_finalize_from_command_line(
                    db_crashtest, {"use_put_entity_one_in": 5}
                )
                self.assertEqual(use_merge_entity, finalized["use_merge_entity"])
                self.assertEqual(
                    put_entity_one_in, finalized["use_put_entity_one_in"]
                )

    def test_merge_entity_parsed_command_line(self):
        # --use_merge_entity=1 through the real parser keeps the feature and
        # turns wide-column mode on, also in a series whose
        # use_put_entity_one_in pick is 0. Seed 2 does not pick the feature at
        # random (see test_merge_entity_seeded_picks()), so the flag decides.
        db_crashtest = self.load_db_crashtest(
            [
                "--initial_random_seed_override=2",
                "blackbox",
                "--use_merge_entity=1",
                "--max_key=100000",
            ]
        )
        finalized = self.merge_entity_finalize_from_command_line(
            db_crashtest, {"use_put_entity_one_in": 0}
        )
        self.assertEqual(1, finalized["use_merge_entity"])
        self.assertEqual(
            db_crashtest._merge_entity_put_entity_one_in,
            finalized["use_put_entity_one_in"],
        )
        self.assertIn("use_merge_entity", db_crashtest._params_from_command_line)

    def test_merge_entity_rejects_explicit_full_merge_v1(self):
        # Explicit --use_merge_entity=1 and --use_full_merge_v1=1 contradict
        # each other, so the series fails before any rule could drop one of
        # them. The error comes before any rule reads use_put_entity_one_in.
        # The pick of 0 is the case where the rule that sets
        # use_put_entity_one_in for an explicit --use_merge_entity=1 would
        # otherwise turn use_full_merge_v1 off without a message.
        for put_entity_one_in in (0, 5):
            with self.subTest(put_entity_one_in=put_entity_one_in):
                db_crashtest = self.load_db_crashtest(
                    [
                        "blackbox",
                        "--use_merge_entity=1",
                        "--use_full_merge_v1=1",
                    ]
                )
                db_crashtest.default_params["use_put_entity_one_in"] = (
                    put_entity_one_in
                )
                args, unknown_args = self.parse_command_line(db_crashtest)
                with self.assertRaisesRegex(ValueError, "use_full_merge_v1"):
                    db_crashtest.gen_cmd_params(args, unknown_args)
        # Either flag alone is accepted, also when the other parameter is 1
        # without being given on the command line.
        for flag in ("--use_merge_entity=1", "--use_full_merge_v1=1"):
            with self.subTest(flag=flag):
                db_crashtest = self.load_db_crashtest(["blackbox", flag])
                db_crashtest.default_params["use_merge_entity"] = 1
                db_crashtest.default_params["use_full_merge_v1"] = 1
                args, unknown_args = self.parse_command_line(db_crashtest)
                params = db_crashtest.gen_cmd_params(args, unknown_args)
                self.assertEqual(1, params["use_merge_entity"])
                self.assertEqual(1, params["use_full_merge_v1"])

    def test_merge_entity_rejects_forwarded_spellings(self):
        # use_merge_entity, use_full_merge_v1 and rejected_merge_entity_one_in in
        # a spelling that the parser does not register would reach db_stress
        # unparsed and override the sanitized flags, so the series fails instead.
        # The first case is the mixed spelling: the single-dash
        # -use_merge_entity=1 would otherwise keep entity merge operands while
        # the wide-column rule drops the explicit V1 request.
        for argv in (
            [
                "blackbox",
                "--use_put_entity_one_in=2",
                "--use_full_merge_v1=1",
                "-use_merge_entity=1",
            ],
            ["blackbox", "--use_merge_entity=1", "-use_full_merge_v1=1"],
            ["blackbox", "-use_merge_entity", "1"],
            ["blackbox", "--nouse_merge_entity"],
            ["blackbox", "-nouse_full_merge_v1"],
            ["blackbox", "--use_merge_entity=1", "-rejected_merge_entity_one_in=20"],
            ["blackbox", "-rejected_merge_entity_one_in", "20"],
        ):
            with self.subTest(argv=argv):
                db_crashtest = self.load_db_crashtest(argv)
                args, unknown_args = self.parse_command_line(db_crashtest)
                with self.assertRaisesRegex(ValueError, "Pass these flags as"):
                    db_crashtest.gen_cmd_params(args, unknown_args)

    def test_merge_entity_not_picked_with_options_file(self):
        # db_stress takes the merge operator from --options_file and rejects
        # use_merge_entity with it, so a series with --options_file (an
        # argument forwarded to db_stress without a check) does not pick the
        # feature at random. An explicit --use_merge_entity=1 is kept, so that
        # db_stress reports the conflict.
        for argv, expected in (
            (["blackbox", "--options_file=/tmp/OPTIONS"], 0),
            (["blackbox", "--options_file", "/tmp/OPTIONS"], 0),
            (["blackbox", "-options_file=/tmp/OPTIONS"], 0),
            (["blackbox", "-options_file", "/tmp/OPTIONS"], 0),
            (["blackbox", "--options_file_x=1"], 1),
            (["blackbox", "--use_merge_entity=1", "--options_file=/tmp/OPTIONS"], 1),
            (["blackbox"], 1),
        ):
            with self.subTest(argv=argv):
                db_crashtest = self.load_db_crashtest(argv)
                db_crashtest.default_params["use_merge_entity"] = 1
                args, unknown_args = self.parse_command_line(db_crashtest)
                params = db_crashtest.gen_cmd_params(args, unknown_args)
                self.assertEqual(expected, params["use_merge_entity"])

    def test_rejected_merge_entity_not_picked_with_options_file(self):
        # db_stress rejects rejected_merge_entity_one_in with --options_file too,
        # so a series with --options_file does not pick it at random. A value
        # given on the command line is kept, so that db_stress reports the
        # conflict.
        flag = "--rejected_merge_entity_one_in=20"
        for argv, expected in (
            (["blackbox", "--options_file=/tmp/OPTIONS"], 0),
            (["blackbox", "-options_file", "/tmp/OPTIONS"], 0),
            (["blackbox", flag, "--options_file=/tmp/OPTIONS"], 20),
            (["blackbox"], 100),
        ):
            with self.subTest(argv=argv):
                db_crashtest = self.load_db_crashtest(argv)
                db_crashtest.default_params["rejected_merge_entity_one_in"] = 100
                args, unknown_args = self.parse_command_line(db_crashtest)
                params = db_crashtest.gen_cmd_params(args, unknown_args)
                self.assertEqual(expected, params["rejected_merge_entity_one_in"])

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
