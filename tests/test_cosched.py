"""Regression tests for the coscheduler entrypoint and core scheduling helpers.

The suite is intentionally split into six groups:
- main() routing and push behavior in file and fetch modes
- delay/rounding/minimum-duration edge cases inside the scheduler
- placement limits checked over a fixed set of random schedules
- push/IO helper behavior, including remote chain maps and batch timeouts
- near-duplicate pass deduplication rules
- the generated remote mansched batch script, run in a local bash with stub paths
  (skipped when bash is unavailable)
"""

import importlib.util
import io
import os
import random
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, call, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
COSCHED_PATH = REPO_ROOT / "scripts" / "cosched.py"
SCHEDULE_WITH_PASS = """#  state  pri  satel    telem       date    day    time    durat  post_process
 1  sched   3  metop-3   ahrpt    2026/04/17 107  19:08:50  12:50
"""
HEADER_ONLY_SCHEDULE = "#  state  pri  satel    telem       date    day    time    durat  post_process\n"
REMOTE_CHAIN_MAP = {"ahrpt": 7}
PROFILE_PATH = "/opt/terascan/etc/tscan.bash_profile"
MANSCHED_PATH = "/opt/terascan/bin/mansched"


def find_bash():
    """Return a usable bash path, or None. Skips the WSL launcher on Windows."""
    bash = shutil.which("bash")
    if bash and os.name == "nt":
        windows_dir = os.path.normcase(os.environ.get("SystemRoot", r"C:\Windows"))
        if os.path.normcase(bash).startswith(windows_dir):
            return None
    return bash


BASH = find_bash()


def load_cosched_module():
    """Import scripts/cosched.py under a throwaway module name for each test."""
    spec = importlib.util.spec_from_file_location("cosched_under_test", str(COSCHED_PATH))
    if spec is None or spec.loader is None:
        raise RuntimeError("Unable to load cosched module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_pass(module, start, dur_s, idx, sat=None, telem="ahrpt", pri=1):
    """Build a Pass instance with just the fields each test needs to vary."""
    sat = sat or "sat-{}".format(idx)
    return module.Pass(
        idx=idx,
        state="sched",
        pri=pri,
        sat=sat,
        telem=telem,
        date_str=start.strftime("%Y/%m/%d"),
        doy=start.timetuple().tm_yday,
        time_str=start.strftime("%H:%M:%S"),
        dur_str=module.seconds_to_mmss(dur_s),
        start=start,
        dur_s=dur_s,
    )


def chain_map_mock():
    """Stand-in for fetch_remote_telemetry_chain_map so main() tests never open SSH."""
    return Mock(return_value=REMOTE_CHAIN_MAP)


def run_main(module):
    """Invoke module.main() with its operator-facing stdout/stderr hidden from test output.

    Tests that need to inspect the output wrap cosched.main() with their own
    redirect_stdout/redirect_stderr instead of using this helper; the innermost
    redirect wins.
    """
    with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
        module.main()


class CoschedMainRoutingTests(unittest.TestCase):
    """Exercise CLI routing, fetch-source mapping, and push abort behavior."""

    def test_fetch_mode_preserves_remote_targets_when_local_fetch_fails(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["remote-a-pass"],
            ["remote-b-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(side_effect=RuntimeError("local fetch failed")))
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_schedule",
                    Mock(side_effect=lambda host: SCHEDULE_WITH_PASS),
                )
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        clear_local.assert_not_called()
        push_local.assert_not_called()
        self.assertEqual(schedule_n_channels.call_args[1]["n_channels"], 2)
        self.assertEqual(clear_remote.call_args_list, [call("remote-a"), call("remote-b")])
        self.assertEqual(
            push_remote.call_args_list,
            [
                call(["remote-a-pass"], "remote-a", chain_map=REMOTE_CHAIN_MAP),
                call(["remote-b-pass"], "remote-b", chain_map=REMOTE_CHAIN_MAP),
            ],
        )

    def test_fetch_mode_uses_remote_exclusions_for_surviving_remote_channels(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["remote-a-pass"],
            ["remote-b-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                        "--local-exclude-sat",
                        "local-only",
                        "--remote-exclude-sat",
                        "remote-only",
                        "--exclude-sat",
                        "global-only",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(side_effect=RuntimeError("local fetch failed")))
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_schedule",
                    Mock(side_effect=lambda host: SCHEDULE_WITH_PASS),
                )
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_remote_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))

            run_main(cosched)

        self.assertEqual(
            schedule_n_channels.call_args[1]["channel_exclude_sats"],
            [
                {"global-only", "remote-only"},
                {"global-only", "remote-only"},
            ],
        )

    def test_fetch_mode_skips_header_only_remote_schedule(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(return_value=SCHEDULE_WITH_PASS))
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_schedule",
                    Mock(side_effect=[HEADER_ONLY_SCHEDULE, SCHEDULE_WITH_PASS]),
                )
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        self.assertEqual(schedule_n_channels.call_args[1]["n_channels"], 2)
        clear_local.assert_called_once_with()
        push_local.assert_called_once_with(["local-pass"])
        clear_remote.assert_called_once_with("remote-b")
        push_remote.assert_called_once_with(["remote-pass"], "remote-b", chain_map=REMOTE_CHAIN_MAP)

    def test_fetch_mode_uses_unique_raw_schedule_labels_for_colliding_sources(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-a-pass"],
            ["remote-b-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "ops@station-a:2222",
                        "--remote-host",
                        "station-a",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched.socket, "gethostname", Mock(return_value="station-a"))
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(return_value=SCHEDULE_WITH_PASS))
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_schedule",
                    Mock(side_effect=lambda host: SCHEDULE_WITH_PASS),
                )
            )
            write_raw = stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        # c[0] is the positional-args tuple; call.args needs Python 3.8+.
        labels = [c[0][0] for c in write_raw.call_args_list]
        self.assertEqual(len(labels), 3)
        self.assertEqual(len(set(labels)), 3)
        self.assertEqual(schedule_n_channels.call_args[1]["n_channels"], 3)
        clear_local.assert_called_once_with()
        push_local.assert_called_once_with(["local-pass"])
        self.assertEqual(
            clear_remote.call_args_list,
            [call("ops@station-a:2222"), call("station-a")],
        )
        self.assertEqual(
            push_remote.call_args_list,
            [
                call(["remote-a-pass"], "ops@station-a:2222", chain_map=REMOTE_CHAIN_MAP),
                call(["remote-b-pass"], "station-a", chain_map=REMOTE_CHAIN_MAP),
            ],
        )

    def test_file_mode_keeps_local_then_remote_mapping(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        self.assertEqual(schedule_n_channels.call_args[1]["n_channels"], 2)
        clear_local.assert_called_once_with()
        push_local.assert_called_once_with(["local-pass"])
        clear_remote.assert_called_once_with("remote-a")
        push_remote.assert_called_once_with(["remote-pass"], "remote-a", chain_map=REMOTE_CHAIN_MAP)

    def test_file_mode_aborts_after_local_clear_failure(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(
                patch.object(cosched, "clear_tschedule", Mock(side_effect=RuntimeError("local clear failed")))
            )
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            with self.assertRaises(SystemExit) as exc:
                run_main(cosched)

        self.assertEqual(exc.exception.code, 1)
        clear_local.assert_called_once_with()
        push_local.assert_not_called()
        clear_remote.assert_not_called()
        push_remote.assert_not_called()

    def test_file_mode_aborts_after_local_mansched_failure(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(
                patch.object(cosched, "push_schedule_to_mansched", Mock(side_effect=RuntimeError("mansched failed")))
            )
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            with self.assertRaises(SystemExit) as exc:
                run_main(cosched)

        self.assertEqual(exc.exception.code, 1)
        clear_local.assert_called_once_with()
        push_local.assert_called_once_with(["local-pass"])
        clear_remote.assert_not_called()
        push_remote.assert_not_called()

    def test_negative_scheduling_params_rejected(self):
        cosched = load_cosched_module()
        for flag in ["--gap", "--max-trim", "--min-duration", "--max-start-delay", "--remote-batch-secs-per-pass"]:
            with self.subTest(flag=flag):
                with ExitStack() as stack:
                    stack.enter_context(
                        patch.object(sys, "argv", ["cosched.py", "--fetch", flag, "-1"])
                    )
                    with self.assertRaises(SystemExit) as exc:
                        run_main(cosched)
                    self.assertEqual(exc.exception.code, 2)

    def test_sat_priority_arg_validation_rejected(self):
        cosched = load_cosched_module()
        for entry in ["metop-3", "metop-3=high"]:
            with self.subTest(entry=entry):
                with ExitStack() as stack:
                    stack.enter_context(
                        patch.object(sys, "argv", ["cosched.py", "--fetch", "--sat-priority", entry])
                    )
                    with self.assertRaises(SystemExit) as exc:
                        run_main(cosched)
                    self.assertEqual(exc.exception.code, 2)

    def test_nonpositive_timeout_and_ssh_params_rejected(self):
        cosched = load_cosched_module()
        for flag in [
            "--timeout-secs",
            "--ssh-connect-timeout",
            "--ssh-keepalive-interval",
            "--ssh-keepalive-count-max",
        ]:
            for value in ["0", "-1"]:
                with self.subTest(flag=flag, value=value):
                    with ExitStack() as stack:
                        stack.enter_context(
                            patch.object(sys, "argv", ["cosched.py", "--fetch", flag, value])
                        )
                        with self.assertRaises(SystemExit) as exc:
                            run_main(cosched)
                        self.assertEqual(exc.exception.code, 2)

    def test_fetch_mode_exits_when_all_fetches_fail(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock()

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(side_effect=RuntimeError("local fetch failed")))
            )
            stack.enter_context(
                patch.object(cosched, "fetch_remote_schedule", Mock(side_effect=RuntimeError("remote fetch failed")))
            )
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))

            with self.assertRaises(SystemExit) as exc:
                run_main(cosched)

        self.assertEqual(exc.exception.code, 1)
        schedule_n_channels.assert_not_called()

    def test_file_mode_unmapped_channel_is_written_but_not_pushed(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
            ["unmapped-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "input3.sched",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            write_schedule = stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        self.assertEqual(schedule_n_channels.call_args[1]["n_channels"], 3)
        self.assertEqual(write_schedule.call_count, 4)
        clear_local.assert_called_once_with()
        push_local.assert_called_once_with(["local-pass"])
        clear_remote.assert_called_once_with("remote-a")
        push_remote.assert_called_once_with(["remote-pass"], "remote-a", chain_map=REMOTE_CHAIN_MAP)

    def test_sat_priority_override_applies_case_insensitively(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="MeToP-3", pri=9)
        schedule_n_channels = Mock(return_value=([[scheduled]], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "--sat-priority",
                        "metop-3=2",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))

            run_main(cosched)

        self.assertEqual(scheduled.pri, 2)
        push_local.assert_called_once_with([scheduled])

    def test_fetch_local_schedule_runs_resched_before_listsched_by_default(self):
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout=SCHEDULE_WITH_PASS, stderr=""))

        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched, "RUN_RESCHED_BEFORE_LISTSCHED", True))
            stack.enter_context(patch.object(cosched.os.path, "isfile", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched.os, "access", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched.subprocess, "run", run_mock))

            cosched.fetch_local_schedule()

        command = run_mock.call_args[0][0][2]
        self.assertIn(cosched.RESCHED, command)
        self.assertIn(cosched.LISTSCHED, command)

    def test_fetch_local_schedule_fails_when_resched_missing(self):
        cosched = load_cosched_module()

        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched, "RUN_RESCHED_BEFORE_LISTSCHED", True))
            stack.enter_context(patch.object(cosched.os.path, "isfile", Mock(return_value=False)))
            stack.enter_context(patch.object(cosched.subprocess, "run", Mock()))

            with self.assertRaises(RuntimeError) as exc:
                cosched.fetch_local_schedule()

        self.assertIn("resched not found", str(exc.exception))

    def test_no_resched_switch_skips_resched_in_fetch(self):
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout=SCHEDULE_WITH_PASS, stderr=""))

        with ExitStack() as stack:
            stack.enter_context(patch.object(sys, "argv", ["cosched.py", "--fetch", "--no-resched"]))
            stack.enter_context(patch.object(cosched.subprocess, "run", run_mock))
            stack.enter_context(patch.object(cosched, "write_raw_schedule", Mock(return_value="/tmp/local.sched")))
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", Mock(return_value=([[]], []))))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))

            run_main(cosched)

        command = run_mock.call_args[0][0][2]
        self.assertIn(cosched.LISTSCHED, command)
        self.assertNotIn(cosched.RESCHED, command)

    def test_fetch_mode_out_paths_follow_source_when_local_fetch_fails(self):
        # Regression: --out values were assigned by surviving channel number, so a
        # failed local fetch wrote the remote schedule to the local --out path.
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([["remote-a-pass"]], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                        "--out",
                        "local.out",
                        "--out",
                        "remote.out",
                    ],
                )
            )
            stack.enter_context(
                patch.object(cosched, "fetch_local_schedule", Mock(side_effect=RuntimeError("local fetch failed")))
            )
            stack.enter_context(patch.object(cosched, "fetch_remote_schedule", Mock(return_value=SCHEDULE_WITH_PASS)))
            stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            write_schedule = stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_remote_mansched", Mock()))

            run_main(cosched)

        channel_writes = [c for c in write_schedule.call_args_list if c[0][0] != "/tmp/cosched_not_scheduled"]
        self.assertEqual(channel_writes, [call("remote.out", ["remote-a-pass"])])

    def test_fetch_mode_default_out_paths_follow_source_slot(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([["local-pass"], ["remote-b-pass"]], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "--fetch",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "fetch_local_schedule", Mock(return_value=SCHEDULE_WITH_PASS)))
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_schedule",
                    Mock(side_effect=[RuntimeError("remote-a fetch failed"), SCHEDULE_WITH_PASS]),
                )
            )
            stack.enter_context(
                patch.object(
                    cosched,
                    "write_raw_schedule",
                    Mock(side_effect=lambda label, content: "/tmp/{}.sched".format(label)),
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            write_schedule = stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", chain_map_mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_remote_mansched", Mock()))

            run_main(cosched)

        channel_writes = [
            (Path(c[0][0]).name, c[0][1])
            for c in write_schedule.call_args_list
            if c[0][0] != "/tmp/cosched_not_scheduled"
        ]
        self.assertEqual(
            channel_writes,
            [("cosched_out_1", ["local-pass"]), ("cosched_out_3", ["remote-b-pass"])],
        )

    def test_remote_push_uses_each_remote_hosts_chain_map(self):
        # Regression: remote mansched submissions used the local station's
        # telemetry -> chain map, loading passes on the wrong remote chain.
        cosched = load_cosched_module()
        chain_maps = {"remote-a": {"ahrpt": 4}, "remote-b": {"ahrpt": 6}}
        fetch_chain_map = Mock(side_effect=lambda host: chain_maps[host])
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-a-pass"],
            ["remote-b-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "input3.sched",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", fetch_chain_map))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            run_main(cosched)

        self.assertEqual(fetch_chain_map.call_args_list, [call("remote-a"), call("remote-b")])
        self.assertEqual(
            push_remote.call_args_list,
            [
                call(["remote-a-pass"], "remote-a", chain_map={"ahrpt": 4}),
                call(["remote-b-pass"], "remote-b", chain_map={"ahrpt": 6}),
            ],
        )

    def test_unreachable_remote_aborts_before_any_station_is_cleared(self):
        cosched = load_cosched_module()
        schedule_n_channels = Mock(return_value=([
            ["local-pass"],
            ["remote-pass"],
        ], []))

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "--remote-host",
                        "remote-a",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_telemetry_chain_map",
                    Mock(side_effect=RuntimeError("ssh to remote-a failed (exit 255): ")),
                )
            )
            clear_local = stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            push_local = stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            clear_remote = stack.enter_context(patch.object(cosched, "clear_remote_tschedule", Mock()))
            push_remote = stack.enter_context(
                patch.object(cosched, "push_schedule_to_remote_mansched", Mock())
            )

            with self.assertRaises(SystemExit) as exc:
                run_main(cosched)

        self.assertEqual(exc.exception.code, 1)
        clear_local.assert_not_called()
        push_local.assert_not_called()
        clear_remote.assert_not_called()
        push_remote.assert_not_called()


class CoschedDelayRoundingTests(unittest.TestCase):
    """Cover rounding-sensitive scheduling cases near trim and delay caps."""

    def test_short_pass_that_floors_to_zero_is_unscheduled(self):
        cosched = load_cosched_module()
        short_pass = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 5, 1, sat="short")

        channels, unscheduled = cosched.schedule_n_channels([short_pass], n_channels=1)

        self.assertEqual(channels, [[]])
        self.assertEqual(unscheduled, [short_pass])

    def test_append_trims_previous_pass_to_keep_delay_within_cap(self):
        cosched = load_cosched_module()
        prev = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 170, 1, sat="prev")
        current = make_pass(cosched, datetime(2099, 1, 1, 12, 2, 59), 120, 2, sat="current")

        channels, unscheduled = cosched.schedule_n_channels(
            [prev, current],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=180,
            max_start_delay=180,
            min_duration_seconds=0,
        )

        self.assertEqual(unscheduled, [])
        self.assertEqual(len(channels[0]), 2)
        self.assertEqual(channels[0][0].out_dur_s, 160)
        self.assertEqual(channels[0][1].out_start, datetime(2099, 1, 1, 12, 5, 50))
        self.assertLessEqual(
            int((channels[0][1].out_start - current.start).total_seconds()),
            180,
        )

    def test_insertion_split_does_not_round_following_pass_past_delay_cap(self):
        cosched = load_cosched_module()
        inserted = make_pass(cosched, datetime(2099, 1, 1, 12, 8, 20), 100, 1, sat="inserted")
        following = make_pass(cosched, datetime(2099, 1, 1, 12, 10, 1), 100, 2, sat="following")
        following.out_start = datetime(2099, 1, 1, 12, 13, 0)
        following.out_dur_s = 100

        channel = cosched.ChannelSchedule(
            gap_seconds=190, max_trim_seconds=180, max_start_delay=180, min_duration_seconds=0
        )
        channel.passes.append(following)

        fit = channel.find_insertion(inserted)
        self.assertIsNotNone(fit)
        self.assertFalse(fit.disturbs)
        channel.place(inserted, fit)

        self.assertEqual([p.sat for p in channel.passes], ["inserted", "following"])
        self.assertEqual(channel.passes[0].out_start, inserted.start)
        self.assertEqual(channel.passes[0].out_dur_s, 90)
        self.assertEqual(channel.passes[1].out_start, datetime(2099, 1, 1, 12, 13, 0))
        self.assertEqual(channel.passes[1].out_dur_s, 100)

    def test_append_never_evicts_the_previous_pass(self):
        # A pass that only fits by trimming a placed pass to nothing is unscheduled
        # instead, even with the minimum duration turned off.
        cosched = load_cosched_module()
        prev = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="prev")
        current = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 10), 100, 2, sat="current")

        channels, unscheduled = cosched.schedule_n_channels(
            [prev, current],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=100,
            max_start_delay=180,
            min_duration_seconds=0,
        )

        self.assertEqual([p.sat for p in channels[0]], ["prev"])
        self.assertEqual(channels[0][0].out_dur_s, 100)
        self.assertEqual([p.sat for p in unscheduled], ["current"])
        self.assertIsNone(unscheduled[0].out_start)
        self.assertIsNone(unscheduled[0].out_dur_s)

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "unscheduled.sched"
            cosched.write_schedule(str(path), unscheduled)
            content = path.read_text(encoding="utf-8")

        self.assertIn("12:00:10  01:40", content)

    def test_lower_priority_pass_never_evicts_higher_priority_pass(self):
        # Regression: the priority-1 pass used to be trimmed to zero and dropped for
        # the priority-2 pass, which starts first but is placed second.
        cosched = load_cosched_module()
        high = make_pass(cosched, datetime(2099, 1, 1, 12, 5, 44), 157, 1, sat="high", pri=1)
        low = make_pass(cosched, datetime(2099, 1, 1, 12, 5, 9), 298, 2, sat="low", pri=2)

        channels, unscheduled = cosched.schedule_n_channels([high, low], n_channels=1)

        self.assertEqual([p.sat for p in channels[0]], ["high"])
        self.assertEqual(channels[0][0].out_dur_s, 150)
        self.assertEqual([p.sat for p in unscheduled], ["low"])

    def test_previous_pass_is_trimmed_to_the_minimum_duration_but_not_below(self):
        # prev must shrink to 3:00 for a 12:03:10 start, and to 2:50 for 12:03:00.
        for start, placed in [((12, 3, 10), True), ((12, 3, 0), False)]:
            with self.subTest(start=start):
                cosched = load_cosched_module()
                prev = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 300, 1, sat="prev")
                current = make_pass(cosched, datetime(2099, 1, 1, *start), 600, 2, sat="current")

                channels, unscheduled = cosched.schedule_n_channels([prev, current], n_channels=1)

                self.assertEqual([p.sat for p in channels[0]], ["prev", "current"] if placed else ["prev"])
                self.assertEqual(channels[0][0].out_dur_s, 180 if placed else 300)
                self.assertEqual(len(unscheduled), 0 if placed else 1)

    def test_inserted_pass_is_trimmed_to_the_minimum_duration_but_not_below(self):
        # The following pass has no delay left, so the inserted pass takes all the trimming.
        for start, placed in [((12, 0, 0), True), ((12, 0, 10), False)]:
            with self.subTest(start=start):
                cosched = load_cosched_module()
                channel = cosched.ChannelSchedule(
                    gap_seconds=190, max_trim_seconds=180, max_start_delay=180, min_duration_seconds=180
                )
                following = make_pass(cosched, datetime(2099, 1, 1, 12, 3, 10), 600, 1, sat="following")
                following.out_start = datetime(2099, 1, 1, 12, 6, 10)
                following.out_dur_s = 600
                channel.passes.append(following)
                inserted = make_pass(cosched, datetime(2099, 1, 1, *start), 300, 2, sat="inserted")

                fit = channel.find_insertion(inserted)

                self.assertEqual(fit is not None, placed)
                if placed:
                    self.assertEqual(fit.dur_s, 180)

    def test_pass_shorter_than_the_minimum_is_scheduled_but_never_trimmed(self):
        cosched = load_cosched_module()
        short = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 150, 1, sat="short")
        # Fits only if "short" gives up 10 seconds.
        blocked = make_pass(cosched, datetime(2099, 1, 1, 12, 2, 30), 600, 2, sat="blocked")

        channels, unscheduled = cosched.schedule_n_channels([short, blocked], n_channels=1)

        self.assertEqual([p.sat for p in channels[0]], ["short"])
        self.assertEqual(channels[0][0].out_dur_s, 150)
        self.assertEqual([p.sat for p in unscheduled], ["blocked"])

    def test_excluded_pass_on_all_channels_is_unscheduled(self):
        cosched = load_cosched_module()
        blocked = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="blocked")

        channels, unscheduled = cosched.schedule_n_channels(
            [blocked],
            n_channels=2,
            channel_exclude_sats=[{"blocked"}, {"blocked"}],
        )

        self.assertEqual(channels, [[], []])
        self.assertEqual(len(unscheduled), 1)
        self.assertIs(unscheduled[0], blocked)

    def test_insertion_split_and_fallback_reject_when_later_delay_budget_exhausted(self):
        cosched = load_cosched_module()
        inserted = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="inserted")
        following_1 = make_pass(cosched, datetime(2099, 1, 1, 12, 3, 0), 100, 2, sat="following-1")
        following_2 = make_pass(cosched, datetime(2099, 1, 1, 12, 6, 30), 100, 3, sat="following-2")
        following_1.out_start = datetime(2099, 1, 1, 12, 3, 0)
        following_1.out_dur_s = 100
        following_2.out_start = datetime(2099, 1, 1, 12, 9, 0)
        following_2.out_dur_s = 100

        channel = cosched.ChannelSchedule(
            gap_seconds=190, max_trim_seconds=0, max_start_delay=180, min_duration_seconds=0
        )
        channel.passes.extend([following_1, following_2])

        self.assertIsNone(channel.find_insertion(inserted))

    def test_append_trim_to_zero_falls_back_when_predecessor_blocks_delay_cap(self):
        # Regression: appending late-pri used to trim "second" to zero, remove it,
        # then crash with RuntimeError because the renormalized start against
        # "first" exceeded the delay cap. The candidate must be rejected instead,
        # letting the insertion fallback place the pass without removing anything.
        cosched = load_cosched_module()
        first = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 240, 1, sat="first", pri=1)
        second = make_pass(cosched, datetime(2099, 1, 1, 12, 8, 0), 100, 2, sat="second", pri=1)
        late_pri = make_pass(cosched, datetime(2099, 1, 1, 12, 4, 0), 100, 3, sat="late-pri", pri=2)

        channels, unscheduled = cosched.schedule_n_channels(
            [first, second, late_pri],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=180,
            max_start_delay=180,
            min_duration_seconds=0,
        )

        self.assertEqual(unscheduled, [])
        self.assertEqual([p.sat for p in channels[0]], ["first", "late-pri", "second"])
        self.assertEqual(channels[0][0].out_dur_s, 230)
        self.assertEqual(channels[0][1].out_start, datetime(2099, 1, 1, 12, 7, 0))
        self.assertEqual(channels[0][1].out_dur_s, 50)
        self.assertEqual(channels[0][2].out_start, datetime(2099, 1, 1, 12, 11, 0))

    def test_insertion_trim_to_zero_rejected_when_predecessor_blocks_delay_cap(self):
        # Regression: with "third" too long to trim, the append attempt fails and
        # insertion between "second" and "third" used to trim "second" to zero,
        # remove it, then crash renormalizing against "first". That position must
        # be rejected so the insertion between "first" and "second" wins instead.
        cosched = load_cosched_module()
        first = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 240, 1, sat="first", pri=1)
        second = make_pass(cosched, datetime(2099, 1, 1, 12, 8, 0), 100, 2, sat="second", pri=1)
        third = make_pass(cosched, datetime(2099, 1, 1, 12, 16, 0), 400, 3, sat="third", pri=1)
        late_pri = make_pass(cosched, datetime(2099, 1, 1, 12, 4, 0), 100, 4, sat="late-pri", pri=2)

        channels, unscheduled = cosched.schedule_n_channels(
            [first, second, third, late_pri],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=180,
            max_start_delay=180,
            min_duration_seconds=0,
        )

        self.assertEqual(unscheduled, [])
        self.assertEqual([p.sat for p in channels[0]], ["first", "late-pri", "second", "third"])
        self.assertEqual(channels[0][0].out_dur_s, 230)
        self.assertEqual(channels[0][1].out_start, datetime(2099, 1, 1, 12, 7, 0))
        self.assertEqual(channels[0][1].out_dur_s, 50)
        self.assertEqual(channels[0][2].out_start, datetime(2099, 1, 1, 12, 11, 0))
        self.assertEqual(channels[0][3].out_start, datetime(2099, 1, 1, 12, 16, 0))

    def test_insertion_never_evicts_the_previous_pass(self):
        cosched = load_cosched_module()
        prev = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="prev", pri=1)
        inserted = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 10), 100, 2, sat="inserted", pri=2)
        following = make_pass(cosched, datetime(2099, 1, 1, 12, 7, 0), 200, 3, sat="following", pri=1)

        channels, unscheduled = cosched.schedule_n_channels(
            [prev, inserted, following],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=100,
            max_start_delay=180,
            min_duration_seconds=0,
        )

        self.assertEqual([p.sat for p in channels[0]], ["prev", "following"])
        self.assertEqual(channels[0][0].out_dur_s, 100)
        self.assertEqual(channels[0][1].out_start, datetime(2099, 1, 1, 12, 7, 0))
        self.assertEqual([p.sat for p in unscheduled], ["inserted"])

    def test_append_does_not_evict_later_short_pass(self):
        # Regression: the append path treated the channel's last pass as the
        # predecessor even when it started hours after the new pass, "trimmed" it
        # to zero and dropped it. Both passes fit without touching each other.
        cosched = load_cosched_module()
        later_short = make_pass(cosched, datetime(2099, 1, 1, 18, 0, 0), 170, 1, sat="later-short", pri=1)
        earlier = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 600, 2, sat="earlier", pri=2)

        channels, unscheduled = cosched.schedule_n_channels([later_short, earlier], n_channels=1)

        self.assertEqual(unscheduled, [])
        self.assertEqual([p.sat for p in channels[0]], ["earlier", "later-short"])
        self.assertEqual(channels[0][0].out_start, datetime(2099, 1, 1, 12, 0, 0))
        self.assertEqual(channels[0][1].out_start, datetime(2099, 1, 1, 18, 0, 0))
        self.assertEqual(channels[0][1].out_dur_s, 170)

    def test_append_does_not_evict_later_short_pass_after_real_predecessor(self):
        cosched = load_cosched_module()
        first = make_pass(cosched, datetime(2099, 1, 1, 11, 0, 0), 600, 1, sat="first", pri=1)
        later_short = make_pass(cosched, datetime(2099, 1, 1, 18, 0, 0), 170, 2, sat="later-short", pri=1)
        middle = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 600, 3, sat="middle", pri=2)

        channels, unscheduled = cosched.schedule_n_channels([first, later_short, middle], n_channels=1)

        self.assertEqual(unscheduled, [])
        self.assertEqual([p.sat for p in channels[0]], ["first", "middle", "later-short"])
        self.assertEqual(channels[0][2].out_dur_s, 170)

    def test_insertion_does_not_trim_pass_that_starts_after_inserted_pass(self):
        # Regression: insertion after "following" trimmed it to zero even though it
        # starts after the inserted pass, evicting a higher-priority pass. Only the
        # pass before the insertion point may be trimmed, so "inserted" is rejected.
        cosched = load_cosched_module()
        following = make_pass(cosched, datetime(2099, 1, 1, 12, 8, 0), 100, 1, sat="following", pri=1)
        last = make_pass(cosched, datetime(2099, 1, 1, 14, 0, 0), 600, 2, sat="last", pri=1)
        inserted = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 600, 3, sat="inserted", pri=2)

        channels, unscheduled = cosched.schedule_n_channels(
            [following, last, inserted],
            n_channels=1,
            gap_seconds=190,
            max_trim_seconds=100,
            max_start_delay=180,
        )

        self.assertEqual([p.sat for p in channels[0]], ["following", "last"])
        self.assertEqual(channels[0][0].out_start, datetime(2099, 1, 1, 12, 8, 0))
        self.assertEqual(channels[0][0].out_dur_s, 100)
        self.assertEqual([p.sat for p in unscheduled], ["inserted"])


class CoschedPlacementInvariantTests(unittest.TestCase):
    """Check the placement limits on a fixed set of random schedules."""

    def test_random_schedules_respect_every_limit(self):
        cosched = load_cosched_module()
        for seed in range(1500):
            rng = random.Random(seed)
            gap, max_trim, max_delay, min_duration = (
                rng.choice(values)
                for values in [(0, 60, 190), (0, 60, 180, 600), (10, 60, 180), (0, 180, 185, 300)]
            )
            passes = [
                make_pass(
                    cosched,
                    datetime(2099, 1, 1, 12, 0, 0) + timedelta(seconds=rng.randint(0, 6000)),
                    rng.randint(5, 900),
                    idx,
                    pri=rng.randint(1, 3),
                )
                for idx in range(rng.randint(2, 15))
            ]

            channels, unscheduled = cosched.schedule_n_channels(
                passes,
                n_channels=rng.randint(1, 3),
                gap_seconds=gap,
                max_trim_seconds=max_trim,
                max_start_delay=max_delay,
                min_duration_seconds=min_duration,
            )

            with self.subTest(seed=seed):
                placed = [p for channel in channels for p in channel]
                self.assertEqual(sorted(p.idx for p in placed + unscheduled), list(range(len(passes))))
                for channel in channels:
                    for prev, following in zip(channel, channel[1:]):
                        prev_end = prev.out_start + timedelta(seconds=prev.out_dur_s)
                        self.assertGreaterEqual((following.out_start - prev_end).total_seconds(), gap)
                for p in placed:
                    full = p.dur_s // 10 * 10
                    self.assertEqual((p.out_start.second % 10, p.out_dur_s % 10), (0, 0))
                    self.assertTrue(0 <= (p.out_start - p.start).total_seconds() <= max_delay)
                    self.assertTrue(full - max_trim <= p.out_dur_s <= full)
                    self.assertGreaterEqual(p.out_dur_s, min(full, max(10, min_duration)))


class CoschedPushAndIoTests(unittest.TestCase):
    """Validate command assembly/order and output-path sanitation helpers."""

    def test_push_schedule_to_mansched_orders_by_time_and_skips_zero_duration(self):
        cosched = load_cosched_module()
        late = make_pass(cosched, datetime(2099, 1, 1, 12, 20, 0), 120, 1, sat="late")
        zero = make_pass(cosched, datetime(2099, 1, 1, 12, 10, 0), 0, 2, sat="zero")
        early = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 3, sat="early")
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))

        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched.os.path, "isfile", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched.os, "access", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched.subprocess, "run", run_mock))

            cosched.push_schedule_to_mansched([late, zero, early])

        self.assertEqual(run_mock.call_count, 2)
        first_args = run_mock.call_args_list[0][0][0]
        second_args = run_mock.call_args_list[1][0][0]
        self.assertIn("satellite=early", first_args)
        self.assertIn("satellite=late", second_args)

    def test_push_schedule_to_remote_mansched_requires_host(self):
        cosched = load_cosched_module()

        with self.assertRaises(RuntimeError) as exc:
            cosched.push_schedule_to_remote_mansched([], "")

        self.assertIn("Remote host not provided", str(exc.exception))

    def test_push_schedule_to_remote_mansched_skips_subprocess_for_empty_batch(self):
        cosched = load_cosched_module()
        zero = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 0, 1, sat="zero")

        with ExitStack() as stack:
            run_mock = stack.enter_context(patch.object(cosched.subprocess, "run", Mock()))
            cosched.push_schedule_to_remote_mansched([zero], "remote-a")

        run_mock.assert_not_called()

    def test_write_raw_schedule_sanitizes_label_and_rejects_empty(self):
        cosched = load_cosched_module()

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(cosched, "SCHED_DIR", tmpdir):
                path = cosched.write_raw_schedule("ops@host:2222", "payload")

            self.assertTrue(path.endswith("ops_host_2222.sched"))
            self.assertEqual(Path(path).read_text(encoding="utf-8"), "payload")

        with self.assertRaises(ValueError):
            cosched.write_raw_schedule("", "payload")

    def test_fetch_remote_telemetry_chain_map_parses_remote_config(self):
        cosched = load_cosched_module()
        config = "[system]\nname = gs2\n\n[1]\ntelemetry.name = NPPDB\n\n[2]\ntelemetry.name = ahrpt\n"
        run_mock = Mock(return_value=Mock(returncode=0, stdout=config, stderr=""))

        with patch.object(cosched.subprocess, "run", run_mock):
            chain_map = cosched.fetch_remote_telemetry_chain_map("remote-a")

        self.assertEqual(chain_map, {"nppdb": 1, "ahrpt": 2})
        ssh_args = run_mock.call_args[0][0]
        self.assertEqual(ssh_args[0], "ssh")
        self.assertIn("remote-a", ssh_args)
        self.assertIn(cosched.SYSTEM_CONFIG, ssh_args[-1])

    def test_fetch_remote_telemetry_chain_map_falls_back_when_remote_config_missing(self):
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
        err = io.StringIO()

        with patch.object(cosched.subprocess, "run", run_mock), redirect_stderr(err):
            chain_map = cosched.fetch_remote_telemetry_chain_map("remote-a")

        self.assertEqual(chain_map, cosched._FALLBACK_CHAIN_MAP)
        self.assertIn("using built-in defaults", err.getvalue())

    def test_fetch_remote_telemetry_chain_map_raises_on_ssh_failure(self):
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=255, stdout="", stderr="Permission denied"))

        with patch.object(cosched.subprocess, "run", run_mock):
            with self.assertRaises(RuntimeError) as exc:
                cosched.fetch_remote_telemetry_chain_map("remote-a")

        self.assertIn("failed (exit 255)", str(exc.exception))

    def test_push_schedule_to_remote_mansched_uses_given_chain_map(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3", telem="ahrpt")
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))

        with patch.object(cosched.subprocess, "run", run_mock):
            cosched.push_schedule_to_remote_mansched([scheduled], "remote-a", chain_map={"ahrpt": 7})

        remote_cmd = run_mock.call_args[0][0][-1]
        self.assertIn("chain=7", remote_cmd)

    def test_unknown_telemetry_warns_and_uses_default_chain(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3", telem="mystery")
        err = io.StringIO()

        with redirect_stderr(err):
            args = cosched.build_mansched_args(scheduled, chain_map={"ahrpt": 7})

        self.assertIn("chain={}".format(cosched.DEFAULT_CHAIN), args)
        self.assertIn("no chain mapping for telemetry 'mystery'", err.getvalue())

    def test_remote_mansched_batch_timeout_scales_with_pass_count(self):
        # Regression: the whole remote batch shared one --timeout-secs budget, so a
        # long schedule could time out after clearsched had already emptied the host.
        cosched = load_cosched_module()
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 10 * i, 0), 120, i + 1, sat="sat-{}".format(i))
            for i in range(3)
        ]
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))

        with patch.object(cosched.subprocess, "run", run_mock):
            cosched.push_schedule_to_remote_mansched(passes, "remote-a")

        self.assertEqual(
            run_mock.call_args[1]["timeout"],
            cosched.TIMEOUT_SECS + 3 * cosched.REMOTE_BATCH_SECS_PER_PASS,
        )

    def test_remote_mansched_batch_timeout_error_reports_scaled_timeout(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3")
        expected_timeout = cosched.TIMEOUT_SECS + cosched.REMOTE_BATCH_SECS_PER_PASS
        run_mock = Mock(side_effect=subprocess.TimeoutExpired(cmd="ssh", timeout=expected_timeout))

        with patch.object(cosched.subprocess, "run", run_mock):
            with self.assertRaises(RuntimeError) as exc:
                cosched.push_schedule_to_remote_mansched([scheduled], "remote-a")

        self.assertIn("timed out after {}s on remote-a".format(expected_timeout), str(exc.exception))

    def test_remote_batch_secs_per_pass_option_sets_allowance(self):
        cosched = load_cosched_module()

        with ExitStack() as stack:
            stack.enter_context(
                patch.object(sys, "argv", ["cosched.py", "input1.sched", "--remote-batch-secs-per-pass", "30"])
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", Mock(return_value=([[]], []))))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))

            run_main(cosched)

        self.assertEqual(cosched.remote_batch_timeout(2), cosched.TIMEOUT_SECS + 60)


class CoschedDedupeTests(unittest.TestCase):
    """Verify duplicate selection keeps the intended pass and priority."""

    def test_near_duplicate_keeps_earlier_priority_when_starts_differ(self):
        cosched = load_cosched_module()
        earlier = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="metop-3", pri=5)
        later = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 20), 100, 2, sat="metop-3", pri=1)

        deduped = cosched.dedupe_passes([later, earlier])

        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].start, earlier.start)
        self.assertEqual(deduped[0].pri, 5)

    def test_exact_start_tie_adopts_lower_priority_value(self):
        cosched = load_cosched_module()
        first = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="metop-3", pri=5)
        tied = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 2, sat="metop-3", pri=1)

        deduped = cosched.dedupe_passes([first, tied])

        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].start, first.start)
        self.assertEqual(deduped[0].pri, 1)

    def test_exact_start_tie_keeps_full_payload_from_lower_priority_value(self):
        cosched = load_cosched_module()
        first = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 100, 1, sat="metop-3", pri=5)
        tied = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 240, 2, sat="metop-3", pri=1)

        deduped = cosched.dedupe_passes([first, tied])

        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].idx, tied.idx)
        self.assertEqual(deduped[0].dur_s, tied.dur_s)
        self.assertEqual(deduped[0].pri, tied.pri)


@unittest.skipIf(BASH is None, "bash is not available")
class CoschedRemoteBatchScriptTests(unittest.TestCase):
    """Run the generated remote mansched script in a local bash.

    The TeraScan profile and mansched paths are swapped for temp stubs, so these
    tests never touch a real TeraScan installation.
    """

    def run_batch(self, profile_body, mansched_exit):
        """Run a two-pass batch script; return (process, list of stub mansched calls)."""
        cosched = load_cosched_module()
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="first"),
            make_pass(cosched, datetime(2099, 1, 1, 12, 30, 0), 120, 2, sat="second"),
        ]
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
        with patch.object(cosched.subprocess, "run", run_mock):
            cosched.push_schedule_to_remote_mansched(passes, "remote-a")
        script = shlex.split(run_mock.call_args[0][0][-1])[-1]  # bash -lc <script>

        with tempfile.TemporaryDirectory() as tmpdir:
            profile = Path(tmpdir) / "tscan.bash_profile"
            calls = Path(tmpdir) / "mansched_calls"
            mansched = Path(tmpdir) / "mansched"
            profile.write_text(profile_body)
            mansched.write_text(
                '#!/bin/sh\necho "$@" >> {}\nexit {}\n'.format(shlex.quote(calls.as_posix()), mansched_exit)
            )
            mansched.chmod(0o755)
            self.assertIn("source " + PROFILE_PATH, script)
            self.assertIn(MANSCHED_PATH, script)
            script = script.replace("source " + PROFILE_PATH, "source " + shlex.quote(profile.as_posix()))
            script = script.replace(MANSCHED_PATH, shlex.quote(mansched.as_posix()))
            proc = subprocess.run(
                [BASH, "-c", script],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=60,
            )
            call_lines = calls.read_text().splitlines() if calls.exists() else []
        return proc, call_lines

    def test_batch_stops_before_mansched_when_profile_source_fails(self):
        # Regression: "source ... && set -e" skipped set -e when sourcing failed,
        # then ran every mansched line anyway.
        proc, calls = self.run_batch("return 1\n", mansched_exit=0)

        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(calls, [])
        self.assertIn("failed to source", proc.stderr)

    def test_batch_stops_at_first_failing_mansched(self):
        proc, calls = self.run_batch("# profile stub\n", mansched_exit=3)

        self.assertEqual(proc.returncode, 3)
        self.assertEqual(len(calls), 1)
        self.assertIn("satellite=first", calls[0])

    def test_failing_command_inside_profile_does_not_abort_batch(self):
        # set -e is enabled only after the profile is sourced, so a failing command
        # inside an otherwise successful profile must not stop the batch.
        proc, calls = self.run_batch("false\nexport TSCAN_STUB=1\n", mansched_exit=0)

        self.assertEqual(proc.returncode, 0)
        self.assertEqual(len(calls), 2)


class CoschedCliGuardTests(unittest.TestCase):
    """CLI acceptance rules and clean failure paths added after code review."""

    def test_duration_over_99_minutes_is_parsed(self):
        # Regression: the duration regex capped minutes at 2 digits, silently
        # dropping passes of 100 minutes or longer without even reporting them
        # unscheduled.
        cosched = load_cosched_module()
        line = cosched.format_output_line(
            1, "sched", 3, "metop-3", "ahrpt", datetime(2099, 1, 1, 19, 8, 50), 6000
        )
        content = cosched.HEADER + "\n" + line + "\n"
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "long.sched"
            path.write_text(content, encoding="utf-8")
            passes = cosched.parse_schedule(str(path))
        self.assertEqual(len(passes), 1)
        self.assertEqual(passes[0].dur_s, 6000)

    def test_unrecognized_lines_are_reported(self):
        cosched = load_cosched_module()
        valid = cosched.format_output_line(
            1, "sched", 3, "metop-3", "ahrpt", datetime(2099, 1, 1, 19, 8, 50), 770
        )
        content = cosched.HEADER + "\n" + valid + "\ngarbage that matches nothing\n"
        err = io.StringIO()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "mixed.sched"
            path.write_text(content, encoding="utf-8")
            with redirect_stderr(err):
                passes = cosched.parse_schedule(str(path))
        self.assertEqual(len(passes), 1)
        self.assertIn("skipped 1 unrecognized line", err.getvalue())

    def test_missing_input_file_exits_cleanly(self):
        # Regression: an unreadable input file raised FileNotFoundError all the
        # way out of main(); the docs promise exit 1 with a clean message.
        cosched = load_cosched_module()
        err = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(sys, "argv", ["cosched.py", "/definitely/missing.sched"])
            )
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(err))
            with self.assertRaises(SystemExit) as exc:
                cosched.main()
        self.assertEqual(exc.exception.code, 1)
        self.assertIn("cannot read input file", err.getvalue())

    def test_fetch_with_positional_inputs_rejected(self):
        # Regression: positional inputs were silently ignored in fetch mode.
        cosched = load_cosched_module()
        with ExitStack() as stack:
            stack.enter_context(patch.object(sys, "argv", ["cosched.py", "--fetch", "in.sched"]))
            stack.enter_context(redirect_stderr(io.StringIO()))
            with self.assertRaises(SystemExit) as exc:
                cosched.main()
        self.assertEqual(exc.exception.code, 2)

    def test_max_start_delay_below_ten_rejected(self):
        # Start times are ceiled to 10-second boundaries, so a cap below 10 s
        # can never place an unaligned pass; reject it instead of scheduling 0.
        cosched = load_cosched_module()
        for value in ["0", "5"]:
            with self.subTest(value=value):
                with ExitStack() as stack:
                    stack.enter_context(
                        patch.object(sys, "argv", ["cosched.py", "--fetch", "--max-start-delay", value])
                    )
                    stack.enter_context(redirect_stderr(io.StringIO()))
                    with self.assertRaises(SystemExit) as exc:
                        cosched.main()
                self.assertEqual(exc.exception.code, 2)

    def test_min_duration_option_reaches_the_scheduler(self):
        for argv, expected in [([], 180), (["--min-duration", "240"], 240)]:
            with self.subTest(argv=argv):
                cosched = load_cosched_module()
                schedule_n_channels = Mock(return_value=([[]], []))
                with ExitStack() as stack:
                    stack.enter_context(patch.object(sys, "argv", ["cosched.py", "input1.sched"] + argv))
                    stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
                    stack.enter_context(patch.object(cosched, "schedule_n_channels", schedule_n_channels))
                    stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
                    stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
                    stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
                    run_main(cosched)
                self.assertEqual(schedule_n_channels.call_args[1]["min_duration_seconds"], expected)

    def test_extra_out_values_warn(self):
        cosched = load_cosched_module()
        err = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(sys, "argv", ["cosched.py", "input1.sched", "--out", "a.out", "--out", "b.out"])
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", Mock(return_value=([[]], []))))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(err))
            cosched.main()
        self.assertIn("no matching channel and will be ignored", err.getvalue())

    def test_empty_channel_is_never_pushed(self):
        # Regression: a channel with no passes still ran clearsched, emptying
        # the station and loading nothing back.
        cosched = load_cosched_module()
        clear_local = Mock()
        push_local = Mock()
        out = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(patch.object(sys, "argv", ["cosched.py", "input1.sched"]))
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", Mock(return_value=([[]], []))))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", clear_local))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", push_local))
            stack.enter_context(redirect_stdout(out))
            cosched.main()
        clear_local.assert_not_called()
        push_local.assert_not_called()
        self.assertIn("has no passes; not pushing", out.getvalue())

    def test_dry_run_prints_plan_without_touching_stations(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3")
        clear_local = Mock()
        push_local = Mock()
        out = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(patch.object(sys, "argv", ["cosched.py", "input1.sched", "--dry-run"]))
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(
                patch.object(cosched, "schedule_n_channels", Mock(return_value=([[scheduled]], [])))
            )
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "clear_tschedule", clear_local))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", push_local))
            stack.enter_context(redirect_stdout(out))
            cosched.main()
        clear_local.assert_not_called()
        push_local.assert_not_called()
        plan = out.getvalue()
        self.assertIn("DRY RUN channel 1", plan)
        self.assertIn("satellite=metop-3", plan)

    def test_chain_map_only_fetched_for_nonempty_remote_channels(self):
        # Regression: every remote host's system.config was read (and an
        # unreachable host aborted the run) even when its channel had no passes.
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)
        fetch_chain_map = chain_map_mock()
        clear_remote = Mock()
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "input3.sched",
                        "--remote-host",
                        "remote-a",
                        "--remote-host",
                        "remote-b",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(
                patch.object(cosched, "schedule_n_channels", Mock(return_value=([[], [scheduled], []], [])))
            )
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(patch.object(cosched, "fetch_remote_telemetry_chain_map", fetch_chain_map))
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", clear_remote))
            stack.enter_context(patch.object(cosched, "push_schedule_to_remote_mansched", Mock()))
            stack.enter_context(redirect_stdout(io.StringIO()))
            cosched.main()
        self.assertEqual(fetch_chain_map.call_args_list, [call("remote-a")])
        clear_remote.assert_called_once_with("remote-a")

    def test_dry_run_survives_unreachable_remote_chain_map(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)
        push_remote = Mock()
        clear_remote = Mock()
        out = io.StringIO()
        err = io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    [
                        "cosched.py",
                        "input1.sched",
                        "input2.sched",
                        "--remote-host",
                        "remote-a",
                        "--dry-run",
                    ],
                )
            )
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "dedupe_passes", Mock(return_value=[])))
            stack.enter_context(
                patch.object(cosched, "schedule_n_channels", Mock(return_value=([[scheduled], [scheduled]], [])))
            )
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))
            stack.enter_context(
                patch.object(
                    cosched,
                    "fetch_remote_telemetry_chain_map",
                    Mock(side_effect=RuntimeError("ssh to remote-a failed (exit 255)")),
                )
            )
            stack.enter_context(patch.object(cosched, "clear_tschedule", Mock()))
            stack.enter_context(patch.object(cosched, "push_schedule_to_mansched", Mock()))
            stack.enter_context(patch.object(cosched, "clear_remote_tschedule", clear_remote))
            stack.enter_context(patch.object(cosched, "push_schedule_to_remote_mansched", push_remote))
            stack.enter_context(redirect_stdout(out))
            stack.enter_context(redirect_stderr(err))
            cosched.main()
        self.assertIn("dry run", err.getvalue())
        clear_remote.assert_not_called()
        push_remote.assert_not_called()


class CoschedWriteSafetyTests(unittest.TestCase):
    """Output writers must not follow pre-created symlinks at predictable paths."""

    def test_write_schedule_refuses_symlink(self):
        cosched = load_cosched_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "target"
            target.write_text("original", encoding="utf-8")
            link = Path(tmpdir) / "link"
            try:
                link.symlink_to(target)
            except NotImplementedError:
                self.skipTest("symlinks are not supported here")
            with self.assertRaises(RuntimeError) as exc:
                cosched.write_schedule(str(link), [])
            self.assertIn("symlink", str(exc.exception))
            self.assertEqual(target.read_text(encoding="utf-8"), "original")

    def test_write_raw_schedule_refuses_symlink(self):
        cosched = load_cosched_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "target"
            target.write_text("original", encoding="utf-8")
            link = Path(tmpdir) / "local_station.sched"
            try:
                link.symlink_to(target)
            except NotImplementedError:
                self.skipTest("symlinks are not supported here")
            with patch.object(cosched, "SCHED_DIR", tmpdir):
                with self.assertRaises(RuntimeError):
                    cosched.write_raw_schedule("local_station", "payload")
            self.assertEqual(target.read_text(encoding="utf-8"), "original")

    def test_get_telemetry_chain_map_is_lazy_and_cached(self):
        # The chain map must not be read at import time, and must be loaded once.
        cosched = load_cosched_module()
        loader = Mock(return_value={"ahrpt": 9})
        with patch.object(cosched, "load_telemetry_chain_map", loader):
            first = cosched.get_telemetry_chain_map()
            second = cosched.get_telemetry_chain_map()
        loader.assert_called_once_with()
        self.assertIs(first, second)
        self.assertEqual(cosched.telemetry_to_chain("AHRPT"), 9)

    def test_describe_push_plan_orders_skips_and_uses_chain_map(self):
        cosched = load_cosched_module()
        late = make_pass(cosched, datetime(2099, 1, 1, 12, 20, 0), 120, 1, sat="late")
        zero = make_pass(cosched, datetime(2099, 1, 1, 12, 10, 0), 0, 2, sat="zero")
        early = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 3, sat="early")
        lines = cosched.describe_push_plan([late, zero, early], chain_map={"ahrpt": 7})
        self.assertEqual(len(lines), 2)
        self.assertIn("satellite=early", lines[0])
        self.assertIn("chain=7", lines[0])
        self.assertIn("satellite=late", lines[1])


if __name__ == "__main__":
    unittest.main()