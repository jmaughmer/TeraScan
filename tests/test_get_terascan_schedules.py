"""Regression tests for scripts/get_terascan_schedules.py.

The module previously had no test coverage at all. subprocess.run is mocked
throughout, so no listsched installation or SSH access is required.
"""

import importlib.util
import io
import os
import socket
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = REPO_ROOT / "scripts" / "get_terascan_schedules.py"


def load_module():
    """Import scripts/get_terascan_schedules.py under a throwaway module name."""
    spec = importlib.util.spec_from_file_location("get_terascan_schedules_under_test", str(MODULE_PATH))
    if spec is None or spec.loader is None:
        raise RuntimeError("Unable to load get_terascan_schedules module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def completed(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


class UmaskRestoreMixin(unittest.TestCase):
    """main() calls os.umask(0o077); keep that from leaking into other tests."""

    def setUp(self):
        probe = os.umask(0o022)
        os.umask(probe)
        self._saved_umask = probe

    def tearDown(self):
        os.umask(self._saved_umask)


class SanitizeLabelTests(unittest.TestCase):
    def test_strips_user_and_port(self):
        module = load_module()
        self.assertEqual(module.sanitize_label("user@host.example.com"), "host.example.com")
        self.assertEqual(module.sanitize_label("host:2222"), "host")

    def test_replaces_unsafe_characters(self):
        module = load_module()
        self.assertEqual(module.sanitize_label("ho st/../../etc/pwd"), "ho_st_.._.._etc_pwd")


class WriteOutputTests(unittest.TestCase):
    def test_writes_inside_output_dir_and_sanitizes(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                path = module.write_output("../evil", "payload")
            self.assertEqual(Path(path).parent, Path(tmpdir))
            written = list(Path(tmpdir).iterdir())
            self.assertEqual(len(written), 1)
            self.assertEqual(written[0].read_text(encoding="utf-8"), "payload")

    def test_empty_label_raises_value_error(self):
        module = load_module()
        with self.assertRaises(ValueError):
            module.write_output("", "payload")

    def test_refuses_to_write_through_symlink(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "target"
            target.write_text("original", encoding="utf-8")
            link = Path(tmpdir) / "station.sched"
            try:
                link.symlink_to(target)
            except NotImplementedError:
                self.skipTest("symlinks are not supported here")
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                with self.assertRaises(RuntimeError) as exc:
                    module.write_output("station", "payload")
            self.assertIn("symlink", str(exc.exception))
            self.assertEqual(target.read_text(encoding="utf-8"), "original")


class RunLocalTests(unittest.TestCase):
    def test_success_returns_stdout(self):
        module = load_module()
        run = Mock(return_value=completed(stdout="sched data\n"))
        with patch.object(module.subprocess, "run", run):
            self.assertEqual(module.run_local(), "sched data\n")
        cmd = run.call_args[0][0]
        self.assertIn("bash", cmd[0])
        self.assertIn(module.LISTSCHED, cmd[2])

    def test_nonzero_exit_raises_runtime_error(self):
        module = load_module()
        run = Mock(return_value=completed(returncode=1, stderr=" boom "))
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_local()
        self.assertIn("listsched failed (exit 1)", str(exc.exception))
        self.assertIn("boom", str(exc.exception))

    def test_timeout_raises_runtime_error(self):
        module = load_module()
        run = Mock(side_effect=subprocess.TimeoutExpired(cmd="listsched", timeout=module.TIMEOUT_SECS))
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_local()
        self.assertIn("timed out after {}s".format(module.TIMEOUT_SECS), str(exc.exception))

    def test_missing_listsched_raises_runtime_error(self):
        module = load_module()
        run = Mock(side_effect=FileNotFoundError())
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_local()
        self.assertIn("listsched not found at", str(exc.exception))


class RunRemoteTests(unittest.TestCase):
    def test_success_returns_stdout_and_uses_single_remote_command(self):
        module = load_module()
        run = Mock(return_value=completed(stdout="remote data\n"))
        with patch.object(module.subprocess, "run", run):
            self.assertEqual(module.run_remote("user@host-a"), "remote data\n")
        argv = run.call_args[0][0]
        self.assertEqual(argv[0], "ssh")
        self.assertEqual(argv[-2], "user@host-a")
        # Regression: the remote command must stay one string so the "&&" is
        # not mangled by ssh joining argv elements with spaces.
        self.assertIn("&&", argv[-1])

    def test_ssh_failure_raises_runtime_error(self):
        module = load_module()
        run = Mock(return_value=completed(returncode=255, stderr="Connection refused"))
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_remote("host-a")
        self.assertIn("ssh to host-a failed (exit 255)", str(exc.exception))
        self.assertIn("Connection refused", str(exc.exception))

    def test_timeout_raises_runtime_error(self):
        module = load_module()
        run = Mock(side_effect=subprocess.TimeoutExpired(cmd="ssh", timeout=module.TIMEOUT_SECS))
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_remote("host-a")
        self.assertIn("ssh to host-a timed out", str(exc.exception))

    def test_missing_ssh_raises_runtime_error(self):
        module = load_module()
        run = Mock(side_effect=FileNotFoundError())
        with patch.object(module.subprocess, "run", run):
            with self.assertRaises(RuntimeError) as exc:
                module.run_remote("host-a")
        self.assertIn("ssh not found on PATH", str(exc.exception))


class MainRoutingTests(UmaskRestoreMixin):
    def test_local_and_remote_success_writes_both_files(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                with patch.object(module, "run_local", Mock(return_value="local data\n")):
                    with patch.object(module, "run_remote", Mock(return_value="remote data\n")) as run_remote:
                        with patch.object(socket, "gethostname", Mock(return_value="station-b")):
                            err = io.StringIO()
                            with redirect_stdout(io.StringIO()), redirect_stderr(err):
                                code = module.main(["--remote", "ops@host-a"])
            self.assertEqual(code, 0)
            self.assertEqual(err.getvalue(), "")
            run_remote.assert_called_once_with("ops@host-a")
            files = {p.name: p.read_text(encoding="utf-8") for p in Path(tmpdir).iterdir()}
            self.assertEqual(files, {"station-b.sched": "local data\n", "host-a.sched": "remote data\n"})
            # Output files must not be world-readable: schedules are operational data.
            mode = (Path(tmpdir) / "station-b.sched").stat().st_mode & 0o777
            self.assertEqual(mode & 0o077, 0)

    def test_remote_failure_exits_1_and_keeps_local_output(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                with patch.object(module, "run_local", Mock(return_value="local data\n")):
                    with patch.object(module, "run_remote", Mock(side_effect=RuntimeError("ssh down"))):
                        err = io.StringIO()
                        with redirect_stdout(io.StringIO()), redirect_stderr(err):
                            code = module.main(["--remote", "host-a"])
            self.assertEqual(code, 1)
            self.assertIn("ssh down", err.getvalue())
            self.assertTrue((Path(tmpdir) / "host-a.sched").exists() is False)
            self.assertTrue(any(p.name.endswith(".sched") for p in Path(tmpdir).iterdir()))

    def test_local_failure_exits_1(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                with patch.object(module, "run_local", Mock(side_effect=RuntimeError("listsched not found"))):
                    err = io.StringIO()
                    with redirect_stdout(io.StringIO()), redirect_stderr(err):
                        code = module.main([])
            self.assertEqual(code, 1)
            self.assertIn("listsched not found", err.getvalue())

    def test_without_remote_never_calls_ssh(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmpdir:
            run_remote = Mock()
            with patch.object(module, "OUTPUT_DIR", tmpdir):
                with patch.object(module, "run_local", Mock(return_value="local data\n")):
                    with patch.object(module, "run_remote", run_remote):
                        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                            code = module.main([])
            self.assertEqual(code, 0)
            run_remote.assert_not_called()


if __name__ == "__main__":
    unittest.main()
