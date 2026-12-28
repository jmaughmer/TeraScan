#!/usr/bin/env python3
"""
Get TeraScan schedules locally (and optionally from a remote host) and write them to /tmp.

Behavior:
- Runs /opt/terascan/bin/listsched locally and writes to /tmp/<hostname>.sched
- If --remote <host> is provided, also runs the same command via SSH on that host and writes to /tmp/<remotehost>.sched

Notes:
- Python 3.6 compatible (RHEL7)
- Exits non-zero if any requested invocation fails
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
TIMEOUT_SECS = 120  # reasonable default timeout per call


def sanitize_label(host: str) -> str:
    """Return a safe filename label derived from a host string.
    Examples:
      'user@host.example.com' -> 'host.example.com'
      'host:2222' -> 'host'
    Only allow [A-Za-z0-9_.-] in the result; replace others with '_'.
    """
    # strip user@
    if "@" in host:
        host = host.split("@", 1)[1]
    # strip :port
    if ":" in host:
        host = host.split(":", 1)[0]
    # sanitize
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
    # Pass the entire remote command as a single string so the remote shell
    # receives it intact; splitting it into separate argv elements causes SSH
    # to join them with spaces, which breaks shell parsing of the "&&".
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

    The /tmp/<label>.sched names this tool writes are predictable from the
    host string, so on shared stations a pre-created symlink must not be able
    to redirect a write elsewhere.
    """
    if os.path.islink(path):
        raise RuntimeError("refusing to write through symlink: {}".format(path))
    return open(path, "w", encoding="utf-8")


def write_output(label: str, content: str) -> str:
    """Write schedule content to a file under OUTPUT_DIR using a sanitized label.

    The label is constrained to characters in [A-Za-z0-9_.-]; all other characters
    are replaced with '_'. This prevents path traversal and other unsafe filenames
    even if an unsanitized label is passed by callers.

    Raises:
        ValueError: If the sanitized label is empty.
        RuntimeError: If the target path is an existing symlink.
    """
    # Sanitize label to ensure it cannot escape OUTPUT_DIR or create unexpected paths.
    safe_label = re.sub(r"[^A-Za-z0-9_.-]", "_", label)
    if not safe_label:
        raise ValueError("label must contain at least one valid character")
    path = os.path.join(OUTPUT_DIR, "{}.sched".format(safe_label))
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

    # Local
    local_host = socket.gethostname()
    try:
        out = run_local()
        path = write_output(sanitize_label(local_host), out)
        print("Wrote local schedule to {}".format(path))
    except Exception as e:  # noqa: BLE001 (broad except acceptable for CLI reporting)
        failures += 1
        print("ERROR: {}".format(e), file=sys.stderr)

    # Remote
    if args.remote:
        try:
            out = run_remote(args.remote)
            path = write_output(sanitize_label(args.remote), out)
            print("Wrote remote schedule to {}".format(path))
        except Exception as e:  # noqa: BLE001
            failures += 1
            print("ERROR: {}".format(e), file=sys.stderr)

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
