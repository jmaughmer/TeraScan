"""Regression tests for antenna_move_test.sh error reporting and settling behavior.

The script is run with stub ac/bc/setqdc commands, so no antenna hardware or
TeraScan installation is needed. The tests are skipped when bash is unavailable.
"""

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "antenna_move_test.sh"


def find_bash():
    """Return a usable bash path, or None. Skips the WSL launcher on Windows."""
    bash = shutil.which("bash")
    if bash and os.name == "nt":
        windows_dir = os.path.normcase(os.environ.get("SystemRoot", r"C:\Windows"))
        if os.path.normcase(bash).startswith(windows_dir):
            return None
    return bash


BASH = find_bash()

AC_STUB = """#!/bin/sh
case "$2" in
  P) echo "${STUB_POSITION:-Az: 3.50 El: 3.50}" ;;
  %) echo "Reply:L87" ;;
  A*|E*) echo "$2" >> "$HOME/moves"; exit "${STUB_MOVE_EXIT:-0}" ;;
  *) exit 0 ;;
esac
"""

# Minimal bc: evaluates the "(<val>*10)/1" expressions to_tenths produces,
# truncating toward zero like scale=0 bc does.
BC_STUB = """#!/bin/sh
sed -e 's|.*(\\([-0-9.]*\\)\\*10)/1|\\1|' | awk '{ printf "%d\\n", $1 * 10 }'
"""


@unittest.skipIf(BASH is None, "bash is not available")
class AntennaMoveTestErrorOutputTests(unittest.TestCase):
    """Errors must reach the terminal both before and after logging starts."""

    def run_script(self, *args, position=None):
        """Run the script with stub dependencies.

        Returns (process, log text, csv text or None when the file was not created).
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            home = Path(tmpdir) / "home"
            stub_bin = Path(tmpdir) / "bin"
            home.mkdir()
            stub_bin.mkdir()
            (stub_bin / "ac").write_text(AC_STUB)
            (stub_bin / "ac").chmod(0o755)
            (stub_bin / "bc").write_text(BC_STUB)
            (stub_bin / "bc").chmod(0o755)
            (stub_bin / "setqdc").write_text("#!/bin/sh\nexit 0\n")
            (stub_bin / "setqdc").chmod(0o755)
            csv = Path(tmpdir) / "out.csv"
            env = dict(os.environ)
            env["HOME"] = str(home)
            env["PATH"] = str(stub_bin) + os.pathsep + env.get("PATH", "")
            if position is not None:
                env["STUB_POSITION"] = position
            proc = subprocess.run(
                [BASH, str(SCRIPT_PATH), "--csv-output", str(csv)] + list(args),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                env=env,
                timeout=60,
            )
            logs = list((home / "logs").glob("*.log"))
            log_text = logs[0].read_text() if logs else ""
            csv_text = csv.read_text() if csv.exists() else None
        return proc, log_text, csv_text

    def test_validation_error_after_log_redirect_reaches_terminal_stderr(self):
        # Regression: die() wrote only to stderr, which the logging redirect sends
        # to the log file, so validation and timeout errors never reached the screen.
        proc, log_text, _ = self.run_script("--az-start", "100", "--az-end", "100")

        self.assertEqual(proc.returncode, 1)
        self.assertIn("ERROR: AZ_START and AZ_END must be different", proc.stderr)
        self.assertIn("ERROR: AZ_START and AZ_END must be different", log_text)

    def test_option_error_before_log_redirect_is_printed_once(self):
        proc, _, _ = self.run_script("--bogus")

        self.assertEqual(proc.returncode, 1)
        self.assertEqual(proc.stderr, "ERROR: Unknown option: --bogus (run with --help)\n")

    def test_tolerances_option_is_validated(self):
        proc, _, _ = self.run_script("--tolerance", "abc")

        self.assertEqual(proc.returncode, 1)
        self.assertIn("TOLERANCE must be an integer", proc.stderr)

    def test_leading_zero_values_are_rejected(self):
        # Regression: is_uint accepted "08"-style values; bash arithmetic then
        # reads them as invalid octal, which silently skipped validation and
        # later aborted the script with no terminal output.
        cases = [
            (["--az-start", "08", "--az-end", "10"], "AZ_START must be an integer"),
            (["--position-timeout", "060"], "POSITION_TIMEOUT must be an integer"),
            (["--tolerance", "020"], "TOLERANCE must be an integer"),
        ]
        for args, message in cases:
            with self.subTest(args=args):
                proc, _, _ = self.run_script(*args)
                self.assertEqual(proc.returncode, 1)
                self.assertIn(message, proc.stderr)

    def test_oversized_values_are_rejected(self):
        # Values beyond 64-bit arithmetic must fail validation, not abort in
        # the middle of a sweep.
        proc, _, _ = self.run_script("--tolerance", "99999999999999999999999")

        self.assertEqual(proc.returncode, 1)
        self.assertIn("TOLERANCE must be an integer", proc.stderr)


@unittest.skipIf(BASH is None, "bash is not available")
class AntennaMoveTestSettlingTests(unittest.TestCase):
    """Position timeout, --skip-on-timeout, and --tolerance behavior.

    All use --position-timeout 1 and stub positions, so each poll cycle is ~1 s.
    """

    def run_script(self, *args, position=None, move_exit=None):
        with tempfile.TemporaryDirectory() as tmpdir:
            home = Path(tmpdir) / "home"
            stub_bin = Path(tmpdir) / "bin"
            home.mkdir()
            stub_bin.mkdir()
            (stub_bin / "ac").write_text(AC_STUB)
            (stub_bin / "ac").chmod(0o755)
            (stub_bin / "bc").write_text(BC_STUB)
            (stub_bin / "bc").chmod(0o755)
            (stub_bin / "setqdc").write_text("#!/bin/sh\nexit 0\n")
            (stub_bin / "setqdc").chmod(0o755)
            csv = Path(tmpdir) / "out.csv"
            env = dict(os.environ)
            env["HOME"] = str(home)
            env["PATH"] = str(stub_bin) + os.pathsep + env.get("PATH", "")
            if position is not None:
                env["STUB_POSITION"] = position
            if move_exit is not None:
                env["STUB_MOVE_EXIT"] = str(move_exit)
            proc = subprocess.run(
                [BASH, str(SCRIPT_PATH), "--csv-output", str(csv), "--position-timeout", "1"] + list(args),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                env=env,
                timeout=60,
            )
            logs = list((home / "logs").glob("*.log"))
            log_text = logs[0].read_text() if logs else ""
            csv_text = csv.read_text() if csv.exists() else None
        return proc, log_text, csv_text

    def test_position_timeout_aborts_by_default(self):
        # Stub position is 180 degrees away from every commanded target.
        proc, log_text, _ = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10", position="Az: 180.00 El: 180.00"
        )

        self.assertEqual(proc.returncode, 1)
        self.assertIn("Antenna did not reach target position within 1s", proc.stderr)
        self.assertIn("Antenna did not reach target position within 1s", log_text)

    def test_skip_on_timeout_warns_continues_and_skips_rows(self):
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10", "--skip-on-timeout",
            position="Az: 180.00 El: 180.00",
        )

        self.assertEqual(proc.returncode, 0)
        self.assertIn("--skip-on-timeout", log_text)
        self.assertIn("position not reached; skipping CSV row", log_text)
        # Header only: every commanded position failed to settle.
        self.assertEqual(len(csv_text.splitlines()), 1)

    def test_tolerance_allows_wider_settling(self):
        # Stub sits 3.5 degrees (35 tenths) off target: outside the default
        # 20-tenths tolerance, inside an explicit --tolerance 40.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10", "--tolerance", "40"
        )

        self.assertEqual(proc.returncode, 0, msg=log_text)
        rows = csv_text.splitlines()
        # Header + both azimuth points, actual azimuth 35 tenths.
        self.assertEqual(len(rows), 3)
        self.assertIn(",35,35,87", rows[1])
        self.assertEqual(rows[0].count(","), 5)

    def test_default_tolerance_is_below_the_stub_offset(self):
        # Pins the largest default tolerance, which needs a step above 20: the default
        # stub sits 35 tenths off target, so widening the default to >= 35 would make
        # this settle (rc 0) instead of timing out. Pairs with
        # test_tolerance_allows_wider_settling.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "100", "--az-step", "100", "--el-start", "0", "--el-end", "0"
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertIn("Antenna did not reach target position within 1s", proc.stderr)
        self.assertEqual(len(csv_text.splitlines()), 1)

    def test_zero_tolerance_is_accepted(self):
        # "0" must pass the strict is_uint (plain zero is valid) and exact
        # readings settle; the off-target second azimuth then times out.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10",
            "--el-start", "0", "--el-end", "0", "--tolerance", "0",
            position="Az: 0.00 El: 0.00",
        )

        self.assertNotIn("TOLERANCE must be an integer", proc.stderr)
        self.assertEqual(proc.returncode, 1, msg=log_text)
        rows = csv_text.splitlines()
        # Header + the exact azimuth 0 row; azimuth 10 is 10 tenths away and
        # fails the zero tolerance.
        self.assertEqual(len(rows), 2)
        self.assertTrue(rows[1].endswith(",0,0,0,0,87"), msg=rows[1])

    def test_malformed_telemetry_never_reports_settled(self):
        # Regression: "Az: ." passed the empty-string guard, bc produced no
        # tenths, and $(( )) read the empty value as 0 - a bogus near-zero
        # position could falsely satisfy the tolerance check.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10",
            "--el-start", "0", "--el-end", "0",
            position="Az: . El: .",
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertIn("Could not parse position", log_text)
        self.assertNotIn("Antenna is in position", log_text)
        self.assertIn("Antenna did not reach target position", proc.stderr)
        self.assertEqual(len(csv_text.splitlines()), 1)

    def test_out_of_range_azimuth_does_not_false_settle(self):
        # Regression: telemetry above 360 degrees made the wrap-around
        # difference negative (3600 - 36050), which always passed the
        # tolerance check and falsely reported settled positions.
        proc, log_text, _ = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10",
            "--el-start", "0", "--el-end", "0", "--tolerance", "40",
            position="Az: 3605.0 El: 0.0",
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertIn("Antenna did not reach target position", proc.stderr)

    def test_wrapped_azimuth_within_tolerance_settles(self):
        # 3600.5 degrees is 0.5 degrees past a full turn: after normalization
        # it is 5 tenths from azimuth 0 and must settle.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10",
            "--el-start", "0", "--el-end", "0", "--tolerance", "40",
            position="Az: 3600.5 El: 0.0",
        )

        self.assertEqual(proc.returncode, 0, msg=log_text)
        rows = csv_text.splitlines()
        self.assertEqual(len(rows), 3)
        # The CSV records the raw telemetry reading, not the normalized one.
        self.assertTrue(rows[1].endswith(",0,0,36005,0,87"), msg=rows[1])

    def test_huge_telemetry_magnitude_is_rejected(self):
        # 1234567890123.0 degrees normalizes through % 3600 to exactly the
        # 1230 target and would falsely "settle". The magnitude cap must
        # reject anything beyond 12 digits of tenths instead: bash's % then
        # silently wraps (and keeps the dividend's sign), which would let
        # garbage readings fake a settled position.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "1230", "--az-end", "1240", "--az-step", "10",
            "--el-start", "0", "--el-end", "0",
            position="Az: 1234567890123.0 El: 0.0",
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertIn("magnitude out of range", log_text)
        self.assertNotIn("Antenna is in position", log_text)
        self.assertEqual(len(csv_text.splitlines()), 1)

    def test_64bit_wrap_telemetry_does_not_false_settle(self):
        # Reported in review: with real bc, 1844674407370954662.0 degrees
        # wrapped through the % 3600 normalization to -139.6 deg, only 1.4
        # deg from the 219.0 deg target - a false settle within the default
        # 2.0 deg tolerance. Whatever the stub bc produces for this value,
        # it must never settle and the run must end in a timeout.
        proc, log_text, _ = self.run_script(
            "--az-start", "2190", "--az-end", "2200", "--az-step", "10",
            "--el-start", "0", "--el-end", "0",
            position="Az: 1844674407370954662.0 El: 0.0",
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertNotIn("Antenna is in position", log_text)
        self.assertIn("Antenna did not reach target position", proc.stderr)

    def test_90_digit_telemetry_is_rejected_not_crashed(self):
        # 90-digit readings exceed even bc's output line width (real bc
        # wraps long output lines); the polling loop must keep rejecting
        # them until the timeout instead of aborting mid-sweep.
        huge = "9" * 90 + ".0"
        proc, log_text, _ = self.run_script(
            "--az-start", "2190", "--az-end", "2200", "--az-step", "10",
            "--el-start", "0", "--el-end", "0",
            position="Az: {} El: 0.0".format(huge),
        )

        self.assertEqual(proc.returncode, 1, msg=log_text)
        self.assertNotIn("Antenna is in position", log_text)
        self.assertIn("Antenna did not reach target position", proc.stderr)

    def test_failed_movement_command_warns_and_continues(self):
        # Regression: errexit+pipefail turned one transient ac failure into an
        # abort with no operator-visible message. Now it warns, and the settle
        # check (position reached anyway) decides the CSV row.
        proc, log_text, csv_text = self.run_script(
            "--az-start", "0", "--az-end", "10", "--az-step", "10",
            "--el-start", "0", "--el-end", "0",
            "--tolerance", "20", position="Az: 0.00 El: 0.00", move_exit=3,
        )

        self.assertEqual(proc.returncode, 0, msg=log_text)
        self.assertIn("initial azimuth positioning failed", log_text)
        self.assertIn("initial elevation positioning failed", log_text)
        self.assertEqual(log_text.count("azimuth movement command failed"), 2)
        self.assertEqual(len(csv_text.splitlines()), 3)


    def test_antenna_that_never_moves_does_not_pass_with_default_options(self):
        # Regression: the default tolerance (2 degrees) was wider than the default step
        # (1 degree), so a stuck antenna still produced good-looking rows.
        cases = [
            ["--az-end", "30"],
            ["--az-end", "30", "--az-step", "30", "--el-end", "10", "--el-step", "10"],
        ]
        for args in cases:
            with self.subTest(args=args):
                proc, log_text, csv_text = self.run_script(*args, position="Az: 0.0 El: 0.0")

                self.assertEqual(proc.returncode, 1, msg=log_text)
                self.assertIn("tolerance: 9 tenths" if len(args) == 2 else "tolerance:", proc.stderr)
                self.assertIn("Tolerance = 9", log_text)
                self.assertEqual(len(csv_text.splitlines()), 2)

    def test_tolerance_as_large_as_the_step_warns(self):
        _, log_text, _ = self.run_script("--az-end", "10", "--tolerance", "10", position="Az: 0.0 El: 0.0")

        self.assertIn("WARNING: the tolerance is not smaller than the step", log_text)

    def test_readings_just_below_zero_settle(self):
        # Regression: a minus sign made the reading unparseable, so the run timed out.
        proc, log_text, csv_text = self.run_script(
            "--az-end", "10", "--tolerance", "20", position="Az: -0.1 El: -0.2"
        )

        self.assertEqual(proc.returncode, 0, msg=log_text)
        self.assertTrue(csv_text.splitlines()[1].endswith(",0,0,-1,-2,87"), msg=csv_text)
        self.assertIn("Differences - Az: 1 tenths, El: 2 tenths", log_text)

    def test_negative_azimuth_is_compared_around_the_circle(self):
        # -180 is 180 degrees, 90 away from 270. Without normalizing, the wrap-around
        # difference is negative and passes any tolerance.
        proc, _, csv_text = self.run_script("--az-start", "2700", "--az-end", "2710", position="Az: -180.0 El: 0.0")

        self.assertEqual(proc.returncode, 1)
        self.assertIn("Az diff: 900 tenths", proc.stderr)
        self.assertEqual(len(csv_text.splitlines()), 1)

    def test_negative_reading_far_from_the_target_does_not_settle(self):
        proc, _, csv_text = self.run_script("--az-end", "10", position="Az: -0.1 El: -45.0")

        self.assertEqual(proc.returncode, 1)
        self.assertIn("El diff: 450 tenths", proc.stderr)
        self.assertEqual(len(csv_text.splitlines()), 1)


@unittest.skipIf(BASH is None, "bash is not available")
class AntennaMoveTestOutputTests(unittest.TestCase):
    """Where the CSV and the terminal messages end up."""

    def setUp(self):
        tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(tmpdir.cleanup)
        self.dir = Path(tmpdir.name)
        self.home = self.dir / "home"
        stub_bin = self.dir / "bin"
        self.home.mkdir()
        stub_bin.mkdir()
        for name, text in [("ac", AC_STUB), ("bc", BC_STUB), ("setqdc", "#!/bin/sh\nexit 0\n")]:
            (stub_bin / name).write_text(text)
            (stub_bin / name).chmod(0o755)
        self.env = dict(os.environ, HOME=str(self.home), STUB_POSITION="Az: 0.0 El: 0.0")
        self.env["PATH"] = str(stub_bin) + os.pathsep + self.env.get("PATH", "")

    def command(self, csv):
        return [BASH, str(SCRIPT_PATH), "--az-end", "10", "--tolerance", "20", "--csv-output", str(csv)]

    def log_text(self):
        return next((self.home / "logs").glob("*.log")).read_text()

    def test_unwritable_csv_path_stops_the_run_before_anything_moves(self):
        # Regression: the CSV was opened after the first move commands, and the error
        # reached only the log.
        proc = subprocess.run(
            self.command(self.dir / "missing" / "out.csv"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            env=self.env,
            timeout=60,
        )

        self.assertEqual(proc.returncode, 1)
        self.assertIn("ERROR: cannot write CSV output file", proc.stderr)
        self.assertFalse((self.home / "moves").exists())

    def test_output_redirected_to_a_file_is_complete(self):
        # Regression: each message reopened the file and emptied it, so only the last was left.
        out = self.dir / "out.txt"
        with out.open("w") as f:
            subprocess.run(
                self.command(self.dir / "out.csv"), stdout=f, stderr=subprocess.STDOUT, env=self.env, timeout=60, check=True
            )

        lines = out.read_text().splitlines()
        self.assertIn("Logging to", lines[0])
        self.assertIn("Antenna movement test complete", lines[-1])
        self.assertEqual(lines, self.log_text().splitlines())

    def test_error_does_not_overwrite_output_redirected_to_a_file(self):
        out = self.dir / "out.txt"
        with out.open("w") as f:
            subprocess.run(
                self.command(self.dir / "missing" / "out.csv"), stdout=f, stderr=subprocess.STDOUT, env=self.env, timeout=60
            )

        lines = out.read_text().splitlines()
        self.assertIn("Logging to", lines[0])
        self.assertIn("ERROR: cannot write CSV output file", lines[-1])

    def test_closed_terminal_does_not_stop_the_sweep_or_the_log(self):
        proc = subprocess.run(
            [BASH, "-c", 'set -o pipefail; "$@" | true', "sh"] + self.command(self.dir / "out.csv"),
            stderr=subprocess.PIPE,
            env=self.env,
            timeout=60,
        )

        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("Antenna movement test complete", self.log_text())
        self.assertEqual(len((self.dir / "out.csv").read_text().splitlines()), 3)


class RepositoryHygieneTests(unittest.TestCase):
    """Line-ending policy: CRLF silently breaks the shell script on Linux."""

    def test_shell_and_python_sources_use_lf(self):
        offenders = []
        for path in sorted(list((REPO_ROOT / "scripts").iterdir()) + list((REPO_ROOT / "tests").iterdir())):
            if path.is_file() and path.suffix in (".sh", ".py"):
                if b"\r" in path.read_bytes():
                    offenders.append(path.name)
        self.assertEqual(offenders, [], "files contain CR bytes (CRLF): {}".format(offenders))

    def test_gitattributes_pins_lf_for_shell_scripts(self):
        attrs = REPO_ROOT / ".gitattributes"
        self.assertTrue(attrs.exists(), ".gitattributes must pin line endings")
        text = attrs.read_text(encoding="utf-8")
        self.assertIn("*.sh text eol=lf", text)


if __name__ == "__main__":
    unittest.main()
