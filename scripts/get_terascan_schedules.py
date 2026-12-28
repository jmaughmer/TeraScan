#!/usr/bin/env python3
"""Write the TeraScan schedule of this host, and optionally of a remote one, to /tmp.

See docs/get_terascan_schedules.md. Runs on Python 3.6+ (RHEL 7), as a single file with no
other dependencies.
"""

import argparse
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
from typing import List, Optional


LISTSCHED = "/opt/terascan/bin/listsched"
OUTPUT_DIR = "/tmp"
TIMEOUT_SECS = 120  # per call


def sanitize_label(host: str) -> str:
    """Return host as a safe file name: no user@ or :port, only [A-Za-z0-9_.-], '_' for the rest."""
    if "@" in host:
        host = host.split("@", 1)[1]
    if ":" in host:
        host = host.split(":", 1)[0]
    return re.sub(r"[^A-Za-z0-9_.-]", "_", host)


def run_captured(argv, timeout):
    # type: (List[str], int) -> subprocess.CompletedProcess
    """Run argv with no input and return the finished process with its output as text.

    Raises subprocess.TimeoutExpired after timeout seconds, once argv and every process
    it started are killed. subprocess.run() would kill only argv itself, and on Python 3.6
    it then waits, with no limit, for the rest to finish. Bytes that are not UTF-8 are
    kept as \\xNN instead of raising.
    """
    with subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,  # or ssh swallows the input of a calling "while read" loop
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="backslashreplace",
        start_new_session=True,  # puts argv in a process group of its own
    ) as proc:
        try:
            out, err = proc.communicate(timeout=timeout)
        except BaseException:  # Ctrl-C no longer reaches the group by itself
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
    return subprocess.CompletedProcess(argv, proc.returncode, out, err)


def run_local() -> str:
    """Run listsched locally and return its stdout as text."""
    try:
        proc = run_captured(
            ["bash", "-c", "source /opt/terascan/etc/tscan.bash_profile; " + LISTSCHED],
            timeout=TIMEOUT_SECS,
        )
    except FileNotFoundError:
        raise RuntimeError("listsched not found at {}".format(LISTSCHED))
    except subprocess.TimeoutExpired:
        raise RuntimeError("listsched timed out after {}s".format(TIMEOUT_SECS))

    if proc.returncode != 0:
        raise RuntimeError("listsched failed (exit {}): {}".format(proc.returncode, proc.stderr.strip()))
    return proc.stdout


def run_remote(host: str) -> str:
    """Run listsched on a remote host via SSH and return stdout as text."""
    # One string, because ssh joins separate argv elements with spaces, which breaks the "&&".
    # bash -c because the remote login shell may not support "source".
    remote_cmd = "bash -c " + shlex.quote("source /opt/terascan/etc/tscan.bash_profile && " + LISTSCHED)
    try:
        # LogLevel=ERROR rather than -q, which would also hide why a connection failed.
        proc = run_captured(
            ["ssh", "-o", "LogLevel=ERROR", "-o", "BatchMode=yes", "-o", "ConnectTimeout=30", host, remote_cmd],
            timeout=TIMEOUT_SECS,
        )
    except FileNotFoundError:
        raise RuntimeError("ssh not found on PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError("ssh to {} timed out after {}s".format(host, TIMEOUT_SECS))

    if proc.returncode != 0:
        raise RuntimeError("ssh to {} failed (exit {}): {}".format(host, proc.returncode, proc.stderr.strip()))
    return proc.stdout


def _open_for_write(path: str):
    """Open path for writing, refusing to follow a pre-existing symlink.

    The file names are predictable, so on a shared station another user could otherwise
    redirect a write.
    """
    if os.path.islink(path):
        raise RuntimeError("refusing to write through symlink: {}".format(path))
    return open(path, "w", encoding="utf-8")


def write_output(host: str, content: str) -> str:
    """Write a host's schedule to OUTPUT_DIR/<label>.sched and return the path.

    Raises ValueError if the host leaves no label, or RuntimeError if the path is a symlink.
    """
    label = sanitize_label(host)
    if not label:
        raise ValueError("label must contain at least one valid character")
    path = os.path.join(OUTPUT_DIR, "{}.sched".format(label))
    with _open_for_write(path) as f:
        f.write(content)
    return path


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Run TeraScan listsched locally and optionally on a remote host, writing outputs to /tmp.")
    parser.add_argument("--remote", "-r", help="Remote host to SSH into and run listsched as well (e.g., host or user@host)")
    args = parser.parse_args(argv)

    # Schedules can contain operational data; keep new files private even in
    # world-writable /tmp.
    os.umask(0o077)

    failures = 0

    try:
        out = run_local()
        path = write_output(socket.gethostname(), out)
        print("Wrote local schedule to {}".format(path))
    except Exception as e:  # noqa: BLE001 (broad except acceptable for CLI reporting)
        failures += 1
        print("ERROR: {}".format(e), file=sys.stderr)

    if args.remote:
        try:
            out = run_remote(args.remote)
            path = write_output(args.remote, out)
            print("Wrote remote schedule to {}".format(path))
        except Exception as e:  # noqa: BLE001
            failures += 1
            print("ERROR: {}".format(e), file=sys.stderr)

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
