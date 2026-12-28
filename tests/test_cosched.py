"""Regression tests for the coscheduler entrypoint and core scheduling helpers.

The suite is intentionally split into six groups:
- main() routing and push behavior in file and fetch modes, on in-memory stations
- delay/rounding/minimum-duration edge cases inside the scheduler
- placement limits checked over a fixed set of random schedules
- the local and remote stations with processes faked, and output-path helpers
- near-duplicate pass deduplication rules
- the generated remote check and load scripts, run in a local bash with stub paths
  (skipped when bash is unavailable)
"""

import importlib.util
import io
import os
import random
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
COSCHED_PATH = REPO_ROOT / "scripts" / "cosched.py"
SCHEDULE_WITH_PASS = """#  state  pri  satel    telem       date    day    time    durat  post_process
 1  sched   3  metop-3   ahrpt    2026/04/17 107  19:08:50  12:50
"""
HEADER_ONLY_SCHEDULE = "#  state  pri  satel    telem       date    day    time    durat  post_process\n"
CHAIN_MAP = {"ahrpt": 7}
PROFILE_PATH = "/opt/terascan/etc/tscan.bash_profile"
CLEARSCHED_PATH = "/opt/terascan/bin/clearsched"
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
    """Build a Pass; its satellite is named after idx unless sat is given."""
    return module.Pass(
        state="sched", pri=pri, sat=sat or "sat-{}".format(idx), telem=telem, start=start, dur_s=dur_s
    )


class InMemoryStation:
    """Stands in for a station in main() tests: it holds a schedule and records loads.

    schedule is the text it was created with until a load clears it, then the list of
    mansched calls loaded since. fail_at makes one step fail: "fetch", "check", "clear"
    or "load" (at the first pass, after the station has been cleared).
    """

    def __init__(self, cosched, name, schedule=SCHEDULE_WITH_PASS, chain_map=None, fail_at=None):
        self.name = name
        self.original = schedule
        self.schedule = schedule
        self.times_prepared = 0
        self._cosched = cosched
        self._chain_map = chain_map or CHAIN_MAP
        self._fail_at = fail_at

    def fetch(self):
        if self._fail_at == "fetch":
            raise RuntimeError("fetch failed")
        return self.schedule

    def prepare(self, passes):
        self.times_prepared += 1
        warnings = []
        commands = self._cosched.mansched_commands(passes, self._chain_map, warnings)
        problem = "check failed" if self._fail_at == "check" else None
        return self._cosched.Load(commands, self._clear_and_load, problem, warnings)

    def _clear_and_load(self, commands):
        if self._fail_at == "clear":
            raise RuntimeError("clear failed")
        self.schedule = []
        for command in commands:
            if self._fail_at == "load":
                raise RuntimeError("load failed")
            self.schedule.append(command)

    @property
    def untouched(self):
        return self.schedule is self.original

    def loaded(self, field="satellite"):
        """Return one mansched argument of every loaded pass, in load order."""
        return [arg.split("=", 1)[1] for command in self.schedule for arg in command if arg.startswith(field + "=")]


def make_stations(cosched, *hosts, **options):
    """Return a local InMemoryStation (key None) plus one per host.

    options gives keyword arguments for single stations by host, with "local" for the
    local one, for example make_stations(cosched, "remote_a", local={"fail_at": "fetch"}).
    """
    return {
        host: InMemoryStation(cosched, host or "local station", **options.get(host or "local", {}))
        for host in (None,) + hosts
    }


def run_with_stations(cosched, argv, stations, channels, parsed=None):
    """Run main() on in-memory stations with a fixed scheduler result.

    channels lists the satellites placed on each channel; parsed, if given, the passes read
    from each input. Returns the exit code, output,
    station settings, scheduler arguments, output files (path -> satellites) and fetched
    file labels.
    """
    result = SimpleNamespace(code=0, settings=None, written={}, labels=[])
    scheduled = [
        [make_pass(cosched, datetime(2099, 1, 1, 12 + n, 0, 0), 600, n, sat=sat) for n, sat in enumerate(sats)]
        for sats in channels
    ]
    result.scheduler = Mock(return_value=(scheduled, []))

    def make_station(host, settings):
        result.settings = settings
        return stations[host]

    def write_schedule(path, passes):
        result.written[path] = [p.sat for p in passes]

    def write_raw_schedule(label, content):
        result.labels.append(label)
        return "/tmp/{}.sched".format(label)

    out, err = io.StringIO(), io.StringIO()
    with ExitStack() as stack:
        stack.enter_context(patch.object(sys, "argv", ["cosched.py"] + argv))
        stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[], side_effect=parsed)))
        stack.enter_context(patch.object(cosched, "schedule_n_channels", result.scheduler))
        stack.enter_context(patch.object(cosched, "write_schedule", write_schedule))
        stack.enter_context(patch.object(cosched, "write_raw_schedule", write_raw_schedule))
        stack.enter_context(redirect_stdout(out))
        stack.enter_context(redirect_stderr(err))
        try:
            cosched.main(make_station)
        except SystemExit as exc:
            result.code = exc.code
    result.out, result.err = out.getvalue(), err.getvalue()
    return result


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
        stations = make_stations(cosched, "remote-a", "remote-b", local={"fail_at": "fetch"})

        result = run_with_stations(
            cosched,
            ["--fetch", "--remote-host", "remote-a", "--remote-host", "remote-b"],
            stations,
            channels=[["remote-a-pass"], ["remote-b-pass"]],
        )

        self.assertEqual(result.code, 0)
        self.assertEqual(result.scheduler.call_args[1]["n_channels"], 2)
        self.assertTrue(stations[None].untouched)
        self.assertEqual(stations["remote-a"].loaded(), ["remote-a-pass"])
        self.assertEqual(stations["remote-b"].loaded(), ["remote-b-pass"])

    def test_fetch_mode_uses_remote_exclusions_for_surviving_remote_channels(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", "remote-b", local={"fail_at": "fetch"})

        result = run_with_stations(
            cosched,
            [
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
            stations,
            channels=[["remote-a-pass"], ["remote-b-pass"]],
        )

        self.assertEqual(
            result.scheduler.call_args[1]["channel_exclude_sats"],
            [
                {"global-only", "remote-only"},
                {"global-only", "remote-only"},
            ],
        )

    def test_fetch_mode_skips_header_only_remote_schedule(self):
        cosched = load_cosched_module()
        stations = make_stations(
            cosched, "remote-a", "remote-b", **{"remote-a": {"schedule": HEADER_ONLY_SCHEDULE}}
        )

        result = run_with_stations(
            cosched,
            ["--fetch", "--remote-host", "remote-a", "--remote-host", "remote-b"],
            stations,
            channels=[["local-pass"], ["remote-pass"]],
        )

        self.assertEqual(result.code, 0)
        self.assertEqual(result.scheduler.call_args[1]["n_channels"], 2)
        self.assertEqual(stations[None].loaded(), ["local-pass"])
        self.assertTrue(stations["remote-a"].untouched)
        self.assertEqual(stations["remote-b"].loaded(), ["remote-pass"])

    def test_fetch_mode_uses_unique_raw_schedule_labels_for_colliding_sources(self):
        cosched = load_cosched_module()
        # Both hosts become "remote_ops_station-a" once sanitized.
        stations = make_stations(cosched, "ops@station-a", "ops_station-a")

        with patch.object(cosched.socket, "gethostname", Mock(return_value="station-a")):
            result = run_with_stations(
                cosched,
                ["--fetch", "--remote-host", "ops@station-a", "--remote-host", "ops_station-a"],
                stations,
                channels=[["local-pass"], ["remote-a-pass"], ["remote-b-pass"]],
            )

        self.assertEqual(
            result.labels, ["local_station-a", "remote_ops_station-a", "remote_ops_station-a_2"]
        )
        self.assertEqual(result.scheduler.call_args[1]["n_channels"], 3)
        self.assertEqual(stations[None].loaded(), ["local-pass"])
        self.assertEqual(stations["ops@station-a"].loaded(), ["remote-a-pass"])
        self.assertEqual(stations["ops_station-a"].loaded(), ["remote-b-pass"])

    def test_file_mode_keeps_local_then_remote_mapping(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a")

        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "--remote-host", "remote-a"],
            stations,
            channels=[["local-pass"], ["remote-pass"]],
        )

        self.assertEqual(result.code, 0)
        self.assertEqual(result.scheduler.call_args[1]["n_channels"], 2)
        self.assertEqual(stations[None].loaded(), ["local-pass"])
        self.assertEqual(stations["remote-a"].loaded(), ["remote-pass"])

    def test_file_mode_aborts_after_local_clear_failure(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", local={"fail_at": "clear"})

        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "--remote-host", "remote-a"],
            stations,
            channels=[["local-pass"], ["remote-pass"]],
        )

        self.assertEqual(result.code, 1)
        self.assertIn("ERROR pushing channel 1: clear failed", result.err)
        self.assertTrue(stations[None].untouched)
        self.assertTrue(stations["remote-a"].untouched)

    def test_file_mode_aborts_after_local_mansched_failure(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", local={"fail_at": "load"})

        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "--remote-host", "remote-a"],
            stations,
            channels=[["local-pass"], ["remote-pass"]],
        )

        self.assertEqual(result.code, 1)
        self.assertIn("ERROR pushing channel 1: load failed", result.err)
        self.assertEqual(stations[None].loaded(), [])
        self.assertTrue(stations["remote-a"].untouched)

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
        stations = make_stations(
            cosched, "remote-a", local={"fail_at": "fetch"}, **{"remote-a": {"fail_at": "fetch"}}
        )

        result = run_with_stations(cosched, ["--fetch", "--remote-host", "remote-a"], stations, channels=[])

        self.assertEqual(result.code, 1)
        result.scheduler.assert_not_called()

    def test_file_mode_unmapped_channel_is_written_but_not_pushed(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a")

        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "input3.sched", "--remote-host", "remote-a"],
            stations,
            channels=[["local-pass"], ["remote-pass"], ["unmapped-pass"]],
        )

        self.assertEqual(result.code, 0)
        self.assertEqual(result.scheduler.call_args[1]["n_channels"], 3)
        self.assertEqual(
            sorted(result.written.values()), [[], ["local-pass"], ["remote-pass"], ["unmapped-pass"]]
        )
        self.assertEqual(stations[None].loaded(), ["local-pass"])
        self.assertEqual(stations["remote-a"].loaded(), ["remote-pass"])
        self.assertIn("No push target configured for channel 3", result.out)

    def test_sat_priority_override_applies_case_insensitively(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched)

        run_with_stations(
            cosched,
            ["input1.sched", "--sat-priority", "metop-3=2"],
            stations,
            channels=[["MeToP-3", "aqua"]],
        )

        self.assertEqual(stations[None].loaded("priority"), ["2", "1"])

    def test_local_fetch_runs_resched_before_listsched_by_default(self):
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout=SCHEDULE_WITH_PASS, stderr=""))

        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched.os.path, "isfile", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched.os, "access", Mock(return_value=True)))
            stack.enter_context(patch.object(cosched, "run_captured", run_mock))

            content = cosched.LocalStation(cosched.StationSettings()).fetch()

        self.assertEqual(content, SCHEDULE_WITH_PASS)
        command = run_mock.call_args[0][0][2]
        self.assertIn("{} && {}".format(cosched.RESCHED, cosched.LISTSCHED), command)

    def test_local_fetch_fails_when_resched_missing(self):
        cosched = load_cosched_module()

        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched.os.path, "isfile", Mock(return_value=False)))
            run_mock = stack.enter_context(patch.object(cosched, "run_captured", Mock()))

            with self.assertRaises(RuntimeError) as exc:
                cosched.LocalStation(cosched.StationSettings()).fetch()

        self.assertIn("resched not found", str(exc.exception))
        run_mock.assert_not_called()

    def test_no_resched_switch_skips_resched_in_fetch(self):
        # Uses the real local station, so this also covers main()'s default make_station.
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout=SCHEDULE_WITH_PASS, stderr=""))

        with ExitStack() as stack:
            stack.enter_context(patch.object(sys, "argv", ["cosched.py", "--fetch", "--no-resched"]))
            stack.enter_context(patch.object(cosched, "run_captured", run_mock))
            stack.enter_context(patch.object(cosched, "write_raw_schedule", Mock(return_value="/tmp/local.sched")))
            stack.enter_context(patch.object(cosched, "parse_schedule", Mock(return_value=[])))
            stack.enter_context(patch.object(cosched, "schedule_n_channels", Mock(return_value=([[]], []))))
            stack.enter_context(patch.object(cosched, "write_schedule", Mock()))

            run_main(cosched)

        run_mock.assert_called_once()
        command = run_mock.call_args[0][0][2]
        self.assertIn(cosched.LISTSCHED, command)
        self.assertNotIn(cosched.RESCHED, command)

    def test_fetch_mode_out_paths_follow_source_when_local_fetch_fails(self):
        # Regression: --out values were assigned by surviving channel number, so a
        # failed local fetch wrote the remote schedule to the local --out path.
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", local={"fail_at": "fetch"})

        result = run_with_stations(
            cosched,
            ["--fetch", "--remote-host", "remote-a", "--out", "local.out", "--out", "remote.out"],
            stations,
            channels=[["remote-a-pass"]],
        )

        self.assertEqual(
            result.written, {"remote.out": ["remote-a-pass"], "/tmp/cosched_not_scheduled": []}
        )

    def test_fetch_mode_default_out_paths_follow_source_slot(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", "remote-b", **{"remote-a": {"fail_at": "fetch"}})

        result = run_with_stations(
            cosched,
            ["--fetch", "--remote-host", "remote-a", "--remote-host", "remote-b"],
            stations,
            channels=[["local-pass"], ["remote-b-pass"]],
        )

        self.assertEqual(
            {Path(path).name: sats for path, sats in result.written.items()},
            {"cosched_out_1": ["local-pass"], "cosched_out_3": ["remote-b-pass"], "cosched_not_scheduled": []},
        )

    def test_remote_push_uses_each_remote_hosts_chain_map(self):
        # Regression: remote mansched submissions used the local station's
        # telemetry -> chain map, loading passes on the wrong remote chain.
        cosched = load_cosched_module()
        stations = make_stations(
            cosched,
            "remote-a",
            "remote-b",
            **{"remote-a": {"chain_map": {"ahrpt": 4}}, "remote-b": {"chain_map": {"ahrpt": 6}}}
        )

        run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "input3.sched", "--remote-host", "remote-a", "--remote-host", "remote-b"],
            stations,
            channels=[["local-pass"], ["remote-a-pass"], ["remote-b-pass"]],
        )

        self.assertEqual(stations["remote-a"].loaded("chain"), ["4"])
        self.assertEqual(stations["remote-b"].loaded("chain"), ["6"])

    def test_failed_check_aborts_before_any_station_is_cleared(self):
        # Regression: only remote stations were checked, so a local station without
        # mansched was cleared before the run failed.
        for failing in [None, "remote-a", "remote-b"]:
            with self.subTest(failing=failing):
                cosched = load_cosched_module()
                stations = make_stations(
                    cosched, "remote-a", "remote-b", **{failing or "local": {"fail_at": "check"}}
                )

                result = run_with_stations(
                    cosched,
                    ["a.sched", "b.sched", "c.sched", "--remote-host", "remote-a", "--remote-host", "remote-b"],
                    stations,
                    channels=[["local-pass"], ["remote-a-pass"], ["remote-b-pass"]],
                )

                self.assertEqual(result.code, 1)
                self.assertIn(
                    "ERROR checking {}: check failed; no schedules were changed".format(stations[failing].name),
                    result.err,
                )
                self.assertTrue(all(station.untouched for station in stations.values()))

    def test_scheduler_gets_each_stations_own_passes(self):
        # Deduplication keeps one copy of a pass that two stations have, but a running pass
        # must keep both of their channels empty.
        cosched = load_cosched_module()
        shared = [make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 600, n, sat="shared") for n in (1, 2)]
        remote_only = make_pass(cosched, datetime(2099, 1, 1, 14, 0, 0), 600, 3)

        result = run_with_stations(
            cosched,
            ["--fetch", "--remote-host", "remote_a"],
            make_stations(cosched, "remote_a"),
            channels=[["shared"], []],
            parsed=[[shared[0]], [shared[1], remote_only]],
        )

        args, kwargs = result.scheduler.call_args
        self.assertEqual(len(args[0]), 2)
        self.assertEqual(kwargs["station_passes"], [[shared[0]], [shared[1], remote_only]])

    def test_stations_are_contacted_at_the_same_time_but_reported_in_order(self):
        def held(function, barrier, delay):
            def call(*args):
                barrier.wait(timeout=10)  # raises unless all three stations are contacted together
                time.sleep(delay)
                return function(*args)

            return call

        cosched = load_cosched_module()
        no_ahrpt = {"chain_map": {"nppdb": 1}}
        stations = make_stations(
            cosched, "remote-a", "remote-b", local=no_ahrpt, **{"remote-a": no_ahrpt, "remote-b": no_ahrpt}
        )
        fetching, checking = threading.Barrier(3), threading.Barrier(3)
        for station, delay in zip(stations.values(), [0.2, 0.1, 0]):
            station.fetch = held(station.fetch, fetching, delay)
            station.prepare = held(station.prepare, checking, delay)
        channels = [["local-pass"], ["remote-a-pass"], ["remote-b-pass"]]

        result = run_with_stations(
            cosched, ["--fetch", "--remote-host", "remote-a", "--remote-host", "remote-b"], stations, channels
        )

        self.assertEqual(result.code, 0, msg=result.err)
        self.assertEqual(
            [line.split(" to ")[0] for line in result.out.splitlines() if line.startswith("Fetched")],
            ["Fetched local schedule", "Fetched remote schedule from remote-a", "Fetched remote schedule from remote-b"],
        )
        self.assertEqual(result.err.count("WARNING: no chain mapping for telemetry 'ahrpt'"), 3)
        self.assertEqual([station.loaded() for station in stations.values()], channels)

    def test_repeated_remote_host_is_rejected(self):
        # Regression: both channels were loaded onto the same station, the second one
        # clearing the first one's passes, and the run exited 0.
        cosched = load_cosched_module()
        for mode in [["--fetch"], ["a.sched", "b.sched", "c.sched"]]:
            with self.subTest(mode=mode):
                stations = make_stations(cosched, "remote-a")
                result = run_with_stations(
                    cosched,
                    mode + ["--remote-host", "remote-a", "--remote-host", "remote-a"],
                    stations,
                    channels=[["local-pass"], ["pass-1"], ["pass-2"]],
                )
                self.assertEqual(result.code, 2)
                self.assertIn("--remote-host remote-a is given more than once", result.err)
                result.scheduler.assert_not_called()
                self.assertTrue(stations["remote-a"].untouched)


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

    def test_channel_stays_empty_until_its_running_pass_ends(self):
        # Regression: a pass already under way was dropped as "past", so its time looked
        # free and the next pass was placed on top of it.
        cosched = load_cosched_module()
        now = datetime.now().replace(microsecond=0)
        running = make_pass(cosched, now - timedelta(minutes=5), 900, 1, sat="running")
        soon = make_pass(cosched, now + timedelta(minutes=5), 600, 2, sat="soon")
        later = make_pass(cosched, now + timedelta(minutes=12), 600, 3, sat="later")
        busy_until = running.start + timedelta(seconds=900)

        channels, unscheduled = cosched.schedule_n_channels(
            [running, soon, later], 1, station_passes=[[running, soon, later]]
        )

        self.assertEqual([p.sat for p in channels[0]], ["later"])
        self.assertGreaterEqual(channels[0][0].out_start, busy_until + timedelta(seconds=190))
        self.assertEqual([p.sat for p in unscheduled], ["running", "soon"])

    def test_running_pass_blocks_only_its_own_station(self):
        cosched = load_cosched_module()
        now = datetime.now().replace(microsecond=0)
        running = make_pass(cosched, now - timedelta(minutes=5), 900, 1, sat="running")
        finished = make_pass(cosched, now - timedelta(minutes=30), 600, 2, sat="finished")
        soon = make_pass(cosched, now + timedelta(minutes=5), 600, 3, sat="soon")

        channels, _ = cosched.schedule_n_channels(
            [running, finished, soon], 2, station_passes=[[running, soon], [finished]]
        )

        self.assertEqual([[p.sat for p in channel] for channel in channels], [[], ["soon"]])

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
                self.assertEqual(sorted(p.sat for p in placed + unscheduled), sorted(p.sat for p in passes))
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
    """Validate what each kind of station runs, and output-path sanitation helpers."""

    def prepare_remote(self, cosched, passes, returncode=0, stdout="", stderr="", settings=None):
        """Prepare a load on RemoteStation "remote-a" with ssh faked.

        Returns the load, the run_captured mock and the load's warnings as one string.
        """
        run_mock = Mock(return_value=Mock(returncode=returncode, stdout=stdout, stderr=stderr))
        station = cosched.RemoteStation("remote-a", settings or cosched.StationSettings())
        with patch.object(cosched, "run_captured", run_mock):
            load = station.prepare(passes)
        return load, run_mock, "\n".join(load.warnings)

    def prepare_local(self, cosched, passes, config=None, missing=()):
        """Prepare a load on LocalStation with a temporary system.config, or none.

        missing lists binaries to report as absent. Returns the load and its warnings as one
        string.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "system.config"
            if config is not None:
                path.write_text(config, encoding="utf-8")
            with ExitStack() as stack:
                stack.enter_context(patch.object(cosched, "SYSTEM_CONFIG", str(path)))
                stack.enter_context(patch.object(cosched, "_is_executable", lambda binary: binary not in missing))
                run_mock = stack.enter_context(patch.object(cosched, "run_captured", Mock()))
                load = cosched.LocalStation(cosched.StationSettings()).prepare(passes)
        run_mock.assert_not_called()
        return load, "\n".join(load.warnings)

    def test_local_load_clears_then_runs_mansched_once_per_pass(self):
        cosched = load_cosched_module()
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 20, 0), 120, 1, sat="late"),
            make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 2, sat="early"),
        ]
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
        load, _ = self.prepare_local(cosched, passes)

        with patch.object(cosched, "run_captured", run_mock), redirect_stdout(io.StringIO()):
            load.run()

        self.assertEqual([c[0][0] for c in run_mock.call_args_list], [[cosched.CLEARSCHED]] + load.commands)
        self.assertIn("satellite=early", load.commands[0])
        self.assertIn("satellite=late", load.commands[1])

    def test_local_station_without_clearsched_or_mansched_is_never_cleared(self):
        # Regression: mansched was looked for only after clearsched had run, so a
        # station without it was left with an empty schedule.
        for binary in [CLEARSCHED_PATH, MANSCHED_PATH]:
            with self.subTest(binary=binary):
                cosched = load_cosched_module()
                scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)
                load, _ = self.prepare_local(cosched, [scheduled], missing=[binary])
                run_mock = Mock()

                self.assertIn("not found or not executable: " + binary, load.problem)
                with patch.object(cosched, "run_captured", run_mock):
                    with self.assertRaises(RuntimeError):
                        load.run()
                run_mock.assert_not_called()

    def test_local_station_without_a_usable_config_warns(self):
        # Regression: the built-in chain numbers were used without any warning.
        for config in [None, "[system]\nname = gs1\n", "not an ini file\n"]:
            with self.subTest(config=config):
                cosched = load_cosched_module()
                scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, telem="ahrpt")

                load, err = self.prepare_local(cosched, [scheduled], config=config)

                self.assertIsNone(load.problem)
                self.assertIn("chain=5", load.commands[0])
                self.assertIn("on local station", err)
                self.assertIn("using built-in defaults", err)

    def test_load_with_a_problem_refuses_to_run(self):
        cosched = load_cosched_module()
        clear_and_load = Mock()

        with self.assertRaises(RuntimeError) as exc:
            cosched.Load([["mansched"]], clear_and_load, problem="station is unreachable").run()

        self.assertIn("station is unreachable", str(exc.exception))
        clear_and_load.assert_not_called()

    def test_load_with_no_commands_leaves_the_station_untouched(self):
        cosched = load_cosched_module()
        clear_and_load = Mock()

        cosched.Load([], clear_and_load).run()

        clear_and_load.assert_not_called()

    def test_fetched_schedule_stays_inside_the_schedule_directory(self):
        cosched = load_cosched_module()
        for host, name in [("ops@host:2222", "remote_ops_host_2222.sched"), ("x/../../evil", "remote_x_.._.._evil.sched")]:
            with self.subTest(host=host), tempfile.TemporaryDirectory() as tmpdir:
                with patch.object(cosched, "SCHED_DIR", tmpdir):
                    path = Path(cosched.write_raw_schedule(cosched.file_label("remote", host, set()), "payload"))

                self.assertEqual(path, Path(tmpdir) / name)
                self.assertEqual(path.read_text(encoding="utf-8"), "payload")

    def test_remote_station_uses_its_own_chain_numbers(self):
        # Regression: remote mansched submissions used the local station's
        # telemetry -> chain map, loading passes on the wrong remote chain.
        cosched = load_cosched_module()
        config = "[system]\nname = gs2\n\n[1]\ntelemetry.name = NPPDB\n\n[2]\ntelemetry.name = ahrpt\n"
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, telem="ahrpt"),
            make_pass(cosched, datetime(2099, 1, 1, 13, 0, 0), 120, 2, telem="nppdb"),
        ]

        load, run_mock, _ = self.prepare_remote(cosched, passes, stdout=config)

        self.assertIsNone(load.problem)
        self.assertIn("chain=2", load.commands[0])
        self.assertIn("chain=1", load.commands[1])
        run_mock.assert_called_once()
        ssh_args = run_mock.call_args[0][0]
        self.assertEqual(ssh_args[0], "ssh")
        self.assertIn("remote-a", ssh_args)
        self.assertIn(cosched.SYSTEM_CONFIG, ssh_args[-1])

    def test_remote_station_without_a_config_uses_built_in_chain_numbers(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, telem="ahrpt")

        load, _, err = self.prepare_remote(cosched, [scheduled], stdout="")

        self.assertIsNone(load.problem)
        self.assertIn("chain=5", load.commands[0])
        self.assertIn("using built-in defaults", err)

    def test_remote_station_that_cannot_be_reached_has_a_problem(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)

        load, _, _ = self.prepare_remote(cosched, [scheduled], returncode=255, stderr="Permission denied")

        self.assertIn("failed (exit 255): Permission denied", load.problem)
        self.assertEqual(len(load.commands), 1)

    def test_remote_load_clears_and_loads_in_one_ssh_session(self):
        # Regression: clearsched and mansched used two SSH sessions, so when the second
        # could not connect the station was left with an empty schedule.
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3")
        load, _, _ = self.prepare_remote(cosched, [scheduled], stdout="[7]\ntelemetry.name = ahrpt\n")
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))

        with patch.object(cosched, "run_captured", run_mock), redirect_stdout(io.StringIO()):
            load.run()

        self.assertIn("chain=7", load.commands[0])
        run_mock.assert_called_once()
        remote_cmd = run_mock.call_args[0][0][-1]
        self.assertLess(remote_cmd.index(cosched.CLEARSCHED), remote_cmd.index(cosched.shell_line(load.commands[0])))

    def test_lost_connection_during_a_remote_load_reports_an_unknown_state(self):
        for returncode, stderr, unknown in [(255, "", True), (255, "Broken pipe", True), (3, "clearsched failed", False)]:
            with self.subTest(returncode=returncode, stderr=stderr):
                cosched = load_cosched_module()
                scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)
                load, _, _ = self.prepare_remote(cosched, [scheduled])
                run_mock = Mock(return_value=Mock(returncode=returncode, stdout="", stderr=stderr))

                with patch.object(cosched, "run_captured", run_mock), redirect_stdout(io.StringIO()):
                    with self.assertRaises(RuntimeError) as exc:
                        load.run()

                self.assertEqual("schedule is unknown" in str(exc.exception), unknown)
                self.assertIn(stderr, str(exc.exception))

    def test_local_station_uses_its_own_chain_numbers(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, telem="AHRPT")

        load, err = self.prepare_local(cosched, [scheduled], config="[9]\ntelemetry.name = ahrpt\n")

        self.assertIn("chain=9", load.commands[0])
        self.assertEqual(err, "")

    def test_mansched_commands_are_ordered_and_skip_zero_length_passes(self):
        cosched = load_cosched_module()
        late = make_pass(cosched, datetime(2099, 1, 1, 12, 20, 0), 120, 1, sat="late")
        zero = make_pass(cosched, datetime(2099, 1, 1, 12, 10, 0), 0, 2, sat="zero")
        early = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 3, sat="early")
        commands = cosched.mansched_commands([late, zero, early], {"ahrpt": 7}, [])
        self.assertEqual(len(commands), 2)
        self.assertIn("satellite=early", commands[0])
        self.assertIn("chain=7", commands[0])
        self.assertIn("satellite=late", commands[1])

    def test_unknown_telemetry_warns_and_uses_default_chain(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3", telem="mystery")
        warnings = []

        commands = cosched.mansched_commands([scheduled], {"ahrpt": 7}, warnings)

        self.assertIn("chain={}".format(cosched.DEFAULT_CHAIN), commands[0])
        self.assertEqual(len(warnings), 1)
        self.assertIn("no chain mapping for telemetry 'mystery'", warnings[0])

    def test_ssh_reports_why_a_connection_failed(self):
        # Regression: ssh -q hid the reason, so the error ended in nothing.
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1)

        _, run_mock, _ = self.prepare_remote(cosched, [scheduled])

        argv = run_mock.call_args[0][0]
        self.assertNotIn("-q", argv)
        self.assertIn("LogLevel=ERROR", argv)

    def test_remote_load_timeout_scales_with_pass_count(self):
        # Regression: the whole remote batch shared one --timeout-secs budget, so a
        # long schedule could time out after clearsched had already emptied the host.
        cosched = load_cosched_module()
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 10 * i, 0), 120, i + 1, sat="sat-{}".format(i))
            for i in range(3)
        ]
        settings = cosched.StationSettings(timeout_secs=100, remote_batch_secs_per_pass=7)
        load, _, _ = self.prepare_remote(cosched, passes, settings=settings)
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))

        with patch.object(cosched, "run_captured", run_mock), redirect_stdout(io.StringIO()):
            load.run()

        self.assertEqual(run_mock.call_args[1]["timeout"], 2 * 100 + 3 * 7)

    def test_remote_load_timeout_reports_scaled_timeout_and_unknown_state(self):
        cosched = load_cosched_module()
        scheduled = make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="metop-3")
        load, _, _ = self.prepare_remote(cosched, [scheduled])
        run_mock = Mock(side_effect=subprocess.TimeoutExpired(cmd="ssh", timeout=250))

        with patch.object(cosched, "run_captured", run_mock), redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError) as exc:
                load.run()

        self.assertIn("timed out after 250s on remote-a", str(exc.exception))
        self.assertIn("schedule is unknown", str(exc.exception))

    def test_station_options_reach_the_stations(self):
        cosched = load_cosched_module()
        options = [
            ("--timeout-secs", "timeout_secs", 120),
            ("--remote-batch-secs-per-pass", "remote_batch_secs_per_pass", 10),
            ("--ssh-connect-timeout", "ssh_connect_timeout", 30),
            ("--ssh-keepalive-interval", "ssh_keepalive_interval", 30),
            ("--ssh-keepalive-count-max", "ssh_keepalive_count_max", 3),
        ]
        for option, field, default in options:
            for argv, expected in [([], default), ([option, "77"], 77)]:
                with self.subTest(option=option, expected=expected):
                    result = run_with_stations(
                        cosched, ["input1.sched"] + argv, make_stations(cosched), channels=[[]]
                    )
                    self.assertEqual(getattr(result.settings, field), expected)


class CoschedRunCapturedTests(unittest.TestCase):
    """Run real processes, because the faked ones cannot show decoding or kill problems."""

    def test_output_that_is_not_utf8_does_not_stop_a_load(self):
        # Regression: one such byte raised after clearsched had emptied the station.
        cosched = load_cosched_module()
        code = "import sys; sys.stdout.buffer.write(b'45' + bytes([0xb0]) + b' ' + bytes([0xc2, 0xb0]))"
        screen = io.TextIOWrapper(io.BytesIO(), encoding="ascii")  # as in cron, with LANG=C

        proc = cosched.run_captured([sys.executable, "-c", code], timeout=30)
        with redirect_stdout(screen):
            cosched._finish_step(proc, "mansched")
        screen.flush()

        self.assertEqual(proc.stdout, "45\\xb0 \u00b0")
        self.assertEqual(screen.buffer.getvalue().split(b"\n")[0].strip(), b"45\\xb0 \\xb0")

    @unittest.skipUnless(BASH and hasattr(os, "killpg"), "needs bash and POSIX process groups")
    def test_timeout_kills_everything_the_command_started(self):
        # Regression: only bash was killed. resched kept running, and Python 3.6 waited for it.
        cosched = load_cosched_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            finished = Path(tmpdir) / "finished"
            script = "(sleep 3; touch {0}) && echo done".format(shlex.quote(str(finished)))
            started = time.monotonic()
            with self.assertRaises(subprocess.TimeoutExpired):
                cosched.run_captured([BASH, "-c", script], timeout=1)
            self.assertLess(time.monotonic() - started, 2.5)
            time.sleep(3)
            self.assertFalse(finished.exists())

    @unittest.skipUnless(BASH and hasattr(os, "killpg"), "needs bash and POSIX process groups")
    def test_ctrl_c_kills_every_command_running_in_parallel(self):
        # Only the main thread gets Ctrl-C; the commands run in other threads and process groups.
        code = (
            "import importlib.util as u, sys; s = u.spec_from_file_location('m', sys.argv[1]);"
            "m = u.module_from_spec(s); s.loader.exec_module(m);"
            "m.in_parallel(lambda f: m.run_captured([sys.argv[2], '-c',"
            " 'touch %s.started; sleep 4; touch %s.finished' % (f, f)], timeout=30), sys.argv[3:])"
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            files = [str(Path(tmpdir) / name) for name in ("a", "b")]
            with subprocess.Popen(
                [sys.executable, "-B", "-c", code, str(COSCHED_PATH), BASH] + files, stderr=subprocess.PIPE
            ) as proc:
                give_up = time.monotonic() + 20
                while len(os.listdir(tmpdir)) < 2 and time.monotonic() < give_up:
                    time.sleep(0.05)
                interrupted = time.monotonic()
                proc.send_signal(signal.SIGINT)
                err = proc.communicate(timeout=30)[1]
            self.assertLess(time.monotonic() - interrupted, 3)
            self.assertIn(b"KeyboardInterrupt", err)
            time.sleep(max(0, interrupted + 4.5 - time.monotonic()))
            self.assertEqual(sorted(os.listdir(tmpdir)), ["a.started", "b.started"])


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
        self.assertIs(deduped[0], tied)
        self.assertEqual(deduped[0].dur_s, tied.dur_s)
        self.assertEqual(deduped[0].pri, tied.pri)


@unittest.skipIf(BASH is None, "bash is not available")
class CoschedRemoteLoadScriptTests(unittest.TestCase):
    """Run the generated remote load script in a local bash.

    The TeraScan profile, clearsched and mansched paths are swapped for temp stubs, so
    these tests never touch a real TeraScan installation.
    """

    def run_load(self, profile_body, clearsched_exit=0, mansched_exit=0):
        """Run a two-pass load script; return (process, list of stub calls in order)."""
        cosched = load_cosched_module()
        passes = [
            make_pass(cosched, datetime(2099, 1, 1, 12, 0, 0), 120, 1, sat="first"),
            make_pass(cosched, datetime(2099, 1, 1, 12, 30, 0), 120, 2, sat="second"),
        ]
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
        station = cosched.RemoteStation("remote-a", cosched.StationSettings())
        with ExitStack() as stack:
            stack.enter_context(patch.object(cosched, "run_captured", run_mock))
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(redirect_stderr(io.StringIO()))
            station.prepare(passes).run()
        script = shlex.split(run_mock.call_args[0][0][-1])[-1]  # bash -lc <script>

        with tempfile.TemporaryDirectory() as tmpdir:
            profile = Path(tmpdir) / "tscan.bash_profile"
            calls = Path(tmpdir) / "calls"
            profile.write_text(profile_body)
            self.assertIn("source " + PROFILE_PATH, script)
            script = script.replace("source " + PROFILE_PATH, "source " + shlex.quote(profile.as_posix()))
            for path, exit_status in [(CLEARSCHED_PATH, clearsched_exit), (MANSCHED_PATH, mansched_exit)]:
                stub = Path(tmpdir) / Path(path).name
                stub.write_text(
                    '#!/bin/sh\necho "{} $*" >> {}\nexit {}\n'.format(
                        stub.name, shlex.quote(calls.as_posix()), exit_status
                    )
                )
                stub.chmod(0o755)
                self.assertIn(path, script)
                script = script.replace(path, shlex.quote(stub.as_posix()))
            proc = subprocess.run(
                [BASH, "-c", script],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=60,
            )
            call_lines = calls.read_text().splitlines() if calls.exists() else []
        return proc, call_lines

    def test_load_stops_before_clearsched_when_profile_source_fails(self):
        # Regression: "source ... && set -e" skipped set -e when sourcing failed,
        # then ran every mansched line anyway.
        proc, calls = self.run_load("return 1\n")

        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(calls, [])
        self.assertIn("failed to source", proc.stderr)

    def test_load_stops_before_mansched_when_clearsched_fails(self):
        proc, calls = self.run_load("# profile stub\n", clearsched_exit=4)

        self.assertEqual(proc.returncode, 4)
        self.assertEqual([line.split()[0] for line in calls], ["clearsched"])
        self.assertIn("clearsched failed", proc.stderr)

    def test_load_stops_at_first_failing_mansched(self):
        proc, calls = self.run_load("# profile stub\n", mansched_exit=3)

        self.assertEqual(proc.returncode, 3)
        self.assertEqual([line.split()[0] for line in calls], ["clearsched", "mansched"])
        self.assertIn("satellite=first", calls[1])

    def test_failing_command_inside_profile_does_not_abort_load(self):
        # set -e is enabled only after the profile is sourced, so a failing command
        # inside an otherwise successful profile must not stop the load.
        proc, calls = self.run_load("false\nexport TSCAN_STUB=1\n")

        self.assertEqual(proc.returncode, 0)
        self.assertEqual([line.split()[0] for line in calls], ["clearsched", "mansched", "mansched"])


@unittest.skipIf(BASH is None, "bash is not available")
class CoschedRemoteCheckScriptTests(unittest.TestCase):
    """Run the generated remote station check in a local bash, with stub paths."""

    def run_check(self, config, binaries):
        """Run the check script where only the given binaries exist; return the process."""
        cosched = load_cosched_module()
        run_mock = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
        with patch.object(cosched, "run_captured", run_mock), redirect_stderr(io.StringIO()):
            cosched.RemoteStation("remote-a", cosched.StationSettings()).prepare([])
        script = shlex.split(run_mock.call_args[0][0][-1])[-1]  # bash -c <script>

        with tempfile.TemporaryDirectory() as tmpdir:
            for path in [CLEARSCHED_PATH, MANSCHED_PATH, cosched.SYSTEM_CONFIG]:
                stub = Path(tmpdir) / Path(path).name
                if path in binaries:
                    stub.write_text("#!/bin/sh\n")
                    stub.chmod(0o755)
                elif path == cosched.SYSTEM_CONFIG and config is not None:
                    stub.write_text(config)
                self.assertIn(path, script)
                script = script.replace(path, shlex.quote(stub.as_posix()))
            return subprocess.run(
                [BASH, "-c", script],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=60,
            )

    def test_check_prints_the_config_when_both_binaries_exist(self):
        for config, output in [("[7]\ntelemetry.name = ahrpt\n",) * 2, (None, "")]:
            with self.subTest(config=config):
                proc = self.run_check(config, [CLEARSCHED_PATH, MANSCHED_PATH])
                self.assertEqual((proc.returncode, proc.stdout), (0, output))

    def test_check_fails_when_a_binary_is_missing(self):
        for present, missing in [(CLEARSCHED_PATH, "mansched"), (MANSCHED_PATH, "clearsched")]:
            with self.subTest(missing=missing):
                proc = self.run_check("[7]\ntelemetry.name = ahrpt\n", [present])
                self.assertEqual(proc.returncode, 127)
                self.assertRegex(proc.stderr, "not found or not executable: .*/{}".format(missing))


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

    def test_impossible_dates_are_skipped_and_reported(self):
        # Regression: a line such as 02/30 ended the run with a traceback.
        cosched = load_cosched_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "in.sched"
            path.write_text(
                SCHEDULE_WITH_PASS + " 2  sched   3  metop-3   ahrpt    2026/02/30 061  19:08:50  12:50\n",
                encoding="utf-8",
            )
            err = io.StringIO()
            with redirect_stderr(err):
                passes = cosched.parse_schedule(str(path))

        self.assertEqual([p.start for p in passes], [datetime(2026, 4, 17, 19, 8, 50)])
        self.assertIn("skipped 1 unrecognized line(s)", err.getvalue())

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
                result = run_with_stations(
                    cosched, ["input1.sched"] + argv, make_stations(cosched), channels=[[]]
                )
                self.assertEqual(result.scheduler.call_args[1]["min_duration_seconds"], expected)

    def test_extra_out_values_warn(self):
        cosched = load_cosched_module()
        result = run_with_stations(
            cosched,
            ["input1.sched", "--out", "a.out", "--out", "b.out"],
            make_stations(cosched),
            channels=[[]],
        )
        self.assertIn("no matching channel and will be ignored", result.err)

    def test_empty_channel_is_never_pushed(self):
        # Regression: a channel with no passes still ran clearsched, emptying
        # the station and loading nothing back.
        cosched = load_cosched_module()
        stations = make_stations(cosched)
        result = run_with_stations(cosched, ["input1.sched"], stations, channels=[[]])
        self.assertTrue(stations[None].untouched)
        self.assertIn("has no passes; not pushing", result.out)

    def test_dry_run_prints_plan_without_touching_stations(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched)
        result = run_with_stations(
            cosched, ["input1.sched", "--dry-run"], stations, channels=[["metop-3", "aqua"]]
        )
        self.assertTrue(stations[None].untouched)
        self.assertIn("DRY RUN channel 1: would clear local station and load:", result.out)

        # The plan is exactly what a real run then loads.
        run_with_stations(cosched, ["input1.sched"], stations, channels=[["metop-3", "aqua"]])
        plan = [line[2:] for line in result.out.splitlines() if line.startswith("  ")]
        self.assertEqual(plan, [cosched.shell_line(command) for command in stations[None].schedule])

    def test_only_stations_with_passes_to_load_are_checked(self):
        # Regression: every remote host's system.config was read (and an
        # unreachable host aborted the run) even when its channel had no passes.
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", "remote-b", **{"remote-b": {"fail_at": "check"}})
        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "input3.sched", "--remote-host", "remote-a", "--remote-host", "remote-b"],
            stations,
            channels=[[], ["remote-a-pass"], []],
        )
        self.assertEqual(result.code, 0)
        self.assertEqual([station.times_prepared for station in stations.values()], [0, 1, 0])
        self.assertEqual(stations["remote-a"].loaded(), ["remote-a-pass"])

    def test_dry_run_survives_unreachable_remote_chain_map(self):
        cosched = load_cosched_module()
        stations = make_stations(cosched, "remote-a", **{"remote-a": {"fail_at": "check"}})
        result = run_with_stations(
            cosched,
            ["input1.sched", "input2.sched", "--remote-host", "remote-a", "--dry-run"],
            stations,
            channels=[["local-pass"], ["remote-pass"]],
        )
        self.assertEqual(result.code, 0)
        self.assertIn("dry run", result.err)
        self.assertIn("satellite=remote-pass", result.out)
        self.assertTrue(stations[None].untouched)
        self.assertTrue(stations["remote-a"].untouched)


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


if __name__ == "__main__":
    unittest.main()
