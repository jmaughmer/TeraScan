#!/usr/bin/env python3
"""Share satellite passes out between TeraScan stations.

Reads one schedule per station, from files or with --fetch from the stations themselves,
removes duplicate passes, and places the rest on one channel per schedule so that every
channel keeps its gap between passes. Each channel then replaces its station's schedule
through clearsched and mansched.

docs/cosched.md describes the placement rules, station checks and failure behavior; --help
lists the options.

Runs on Python 3.6+ (RHEL 7; see the docs for RHEL 6), as a single file with no other
dependencies.
"""

import argparse
import configparser
import copy
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple


HEADER = "#  state  pri  satel    telem       date    day    time    durat  post_process"
LISTSCHED = "/opt/terascan/bin/listsched"
RESCHED = "/opt/terascan/bin/resched"
CLEARSCHED = "/opt/terascan/bin/clearsched"
MANSCHED = "/opt/terascan/bin/mansched"
PROFILE = "/opt/terascan/etc/tscan.bash_profile"  # TeraScan environment for bash
SYSTEM_CONFIG = "/opt/terascan/pass/config/system.config"  # a station's chain numbers
SCHED_DIR = "/tmp"  # where fetched schedules are written
SSH_FAILED = 255  # ssh's own exit status when the connection fails or is lost
DEFAULT_CHAIN = 1

_FALLBACK_CHAIN_MAP = {
    "aquadb": 1,
    "nppdb": 2,
    "jpssdb": 3,
    "jpss2db": 4,
    "ahrpt": 5,
    "rtd": 6,
}


def chain_map_from_config(text: str, station_name: str, warnings: List[str]) -> Dict[str, int]:
    """Return the telemetry-name -> chain-number map in the text of a station's system.config.

    Numeric sections (e.g. ``[1]``, ``[2]``) are chains and their telemetry.name is the
    key, in lowercase. If the text has no usable entries, adds a warning and returns the
    built-in map instead.
    """
    chain_map = {}  # type: Dict[str, int]
    cfg = configparser.RawConfigParser()
    try:
        cfg.read_string(text)
    except configparser.Error as exc:
        warnings.append(
            "could not parse {} on {}: {}; using built-in defaults".format(SYSTEM_CONFIG, station_name, exc)
        )
        return _FALLBACK_CHAIN_MAP
    for section in cfg.sections():
        try:
            chain = int(section)
        except ValueError:
            continue  # skip non-numeric sections (e.g. [antenna-1], [system])
        telem = cfg.get(section, "telemetry.name", fallback="").strip().lower()
        if telem:
            chain_map[telem] = chain
    if not chain_map:
        warnings.append(
            "no telemetry chain map in {} on {}; using built-in defaults".format(SYSTEM_CONFIG, station_name)
        )
        return _FALLBACK_CHAIN_MAP
    return chain_map


class Pass:
    """One satellite pass as requested, plus its adjusted times once it is placed."""

    def __init__(self, state: str, pri: int, sat: str, telem: str, start: datetime, dur_s: int):
        self.state = state
        self.pri = pri
        self.sat = sat
        self.telem = telem
        self.start = start
        self.dur_s = dur_s
        self.out_start = None  # type: Optional[datetime]
        self.out_dur_s = None  # type: Optional[int]


_LINE_RE = re.compile(
    r"^\s*\d+\s+"
    r"(?P<state>\S+)\s+"
    r"(?P<pri>\d+)\s+"
    r"(?P<sat>\S+)\s+"
    r"(?P<telem>\S+)\s+"
    r"(?P<date>\d{4}/\d{2}/\d{2})\s+"
    r"\d{1,3}\s+"
    r"(?P<time>\d{2}:\d{2}:\d{2})\s+"
    r"(?P<dur>\d{1,3}:\d{2})"
)


def parse_duration_to_seconds(s: str) -> int:
    """Convert a 'MM:SS' duration string to an integer number of seconds."""
    mm, ss = s.split(":")
    return int(mm) * 60 + int(ss)


def seconds_to_mmss(total_seconds: int) -> str:
    """Convert an integer number of seconds to a 'MM:SS' string. Clamps negative values to 0."""
    if total_seconds < 0:
        total_seconds = 0
    mm = total_seconds // 60
    ss = total_seconds % 60
    return f"{mm:02d}:{ss:02d}"


def ceil_to_next_10s(dt: datetime) -> datetime:
    """Round a datetime up to the nearest 10-second boundary (no-op if already on one)."""
    remainder = dt.second % 10
    if remainder == 0 and dt.microsecond == 0:
        return dt.replace(microsecond=0)
    add = 10 - remainder
    base = dt.replace(microsecond=0)
    return base + timedelta(seconds=add)


def floor_to_10s_seconds(x: int) -> int:
    """Round an integer number of seconds down to the nearest 10-second boundary."""
    return (x // 10) * 10


def ceil_to_10s_seconds(x: int) -> int:
    """Round an integer number of seconds up to the nearest 10-second boundary."""
    return -(-x // 10) * 10


def floor_to_prev_10s(dt: datetime) -> datetime:
    """Round a datetime down to the previous 10-second boundary."""
    base = dt.replace(microsecond=0)
    return base - timedelta(seconds=base.second % 10)


def start_delay_seconds(original_start: datetime, adjusted_start: datetime) -> int:
    """Return the delay in seconds between the original and adjusted start times."""
    return int((adjusted_start - original_start).total_seconds())


def ceil_start_within_delay(
    original_start: datetime,
    earliest_start: datetime,
    max_start_delay: int,
) -> Optional[datetime]:
    """Return the earliest 10-second-aligned start that stays within the delay cap."""
    adjusted_start = ceil_to_next_10s(earliest_start)
    if start_delay_seconds(original_start, adjusted_start) > max_start_delay:
        return None
    return adjusted_start


def latest_start_within_delay(original_start: datetime, max_start_delay: int) -> Optional[datetime]:
    """Return the latest 10-second-aligned start that stays within the delay cap."""
    latest_start = floor_to_prev_10s(original_start + timedelta(seconds=max_start_delay))
    if latest_start < original_start:
        return None
    return latest_start


def parse_schedule(path: str) -> List[Pass]:
    """Return the passes in a schedule file, warning about lines it cannot read."""
    passes = []  # type: List[Pass]
    skipped = 0
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            m = _LINE_RE.search(line)
            if not m:
                skipped += 1
                continue
            try:
                start = datetime.strptime("{date} {time}".format(**m.groupdict()), "%Y/%m/%d %H:%M:%S")
            except ValueError:  # e.g. 2026/02/30
                skipped += 1
                continue
            dur_s = parse_duration_to_seconds(m.group("dur"))
            passes.append(Pass(m.group("state"), int(m.group("pri")), m.group("sat"), m.group("telem"), start, dur_s))
    if skipped:
        print("WARNING: skipped {} unrecognized line(s) in {}".format(skipped, path), file=sys.stderr)
    return passes


def schedule_content_has_passes(content: str) -> bool:
    """Return True when raw schedule content contains at least one pass entry."""
    return any(_LINE_RE.search(line) for line in content.splitlines())


def dedupe_passes(passes: List[Pass]) -> List[Pass]:
    """Deduplicate passes by satellite, telemetry, and approximate start time.

    Two passes are considered duplicates if they share the same satellite and
    telemetry and their start times differ by at most 30 seconds. When
    duplicates are found the pass with the earlier start time is kept; ties
    on start time are broken by lower priority value (higher priority), then
    first encountered.

    Returns the deduplicated passes sorted by start time.
    """
    NEAR_SECONDS = 30
    sorted_passes = sorted(passes, key=lambda x: x.start)
    result = []  # type: List[Pass]

    for p in sorted_passes:
        matched = False
        # Scan backward through already-accepted passes; once the time gap
        # exceeds NEAR_SECONDS all earlier entries are too far away.
        for i in range(len(result) - 1, -1, -1):
            existing = result[i]
            if (p.start - existing.start).total_seconds() > NEAR_SECONDS:
                break
            if existing.sat.lower() == p.sat.lower() and existing.telem.lower() == p.telem.lower():
                # Duplicate: existing has the earlier start (sorted order);
                # exact start-time ties are won by lower priority value.
                if p.start == existing.start and p.pri < existing.pri:
                    # Keep the whole winning pass, not just its priority.
                    result[i] = p
                matched = True
                break
        if not matched:
            result.append(p)

    return sorted(result, key=lambda x: x.start)


def format_output_line(idx: int, state: str, pri: int, sat: str, telem: str, dt: datetime, dur_s: int) -> str:
    """Return one schedule entry in the column layout of HEADER."""
    date_str = dt.strftime("%Y/%m/%d")
    time_str = dt.strftime("%H:%M:%S")
    doy = dt.timetuple().tm_yday
    dur_str = seconds_to_mmss(dur_s)
    return (
        f"{idx:>2}  {state:<6} {pri:>2}  "
        f"{sat:<8} {telem:<7}  "
        f"{date_str} {doy:>3}  {time_str}  {dur_str}  "
    )


# (index, new start or None, new duration or None) for a placed pass that must change
Adjustment = Tuple[int, Optional[datetime], Optional[int]]


class Fit:
    """One way to fit a pass onto a ChannelSchedule, ready to hand to ChannelSchedule.place()."""

    def __init__(self, position: int, start: datetime, dur_s: int, adjustments: List[Adjustment]):
        self.position = position
        self.start = start
        self.dur_s = dur_s
        self.adjustments = adjustments

    @property
    def disturbs(self) -> bool:
        """True when already-placed passes have to be trimmed or delayed for this fit."""
        return bool(self.adjustments)


class ChannelSchedule:
    """The passes placed on one channel, in time order, and the limits they must respect.

    All the rules for fitting a pass around its neighbours live here: the gap, the
    start-delay and trim caps, the minimum duration, and 10-second rounding. A placed
    pass may be trimmed or delayed within those limits but is never removed.
    find_append() and find_insertion() only look; place() makes the change.
    """

    def __init__(self, gap_seconds, max_trim_seconds, max_start_delay, min_duration_seconds, busy_until=None):
        # type: (int, int, int, int, Optional[datetime]) -> None
        self.passes = []  # type: List[Pass]
        self._busy_until = busy_until  # end of the pass the station is already running, if any
        self._gap = timedelta(seconds=gap_seconds)
        self._max_trim = floor_to_10s_seconds(max_trim_seconds)
        self._max_start_delay = max_start_delay
        # At least one 10-second step, so trimming can never remove a pass entirely.
        self._min_duration = max(10, ceil_to_10s_seconds(min_duration_seconds))

    def find_append(self, p: Pass) -> Optional[Fit]:
        """Return the fit for p after the last placed pass, or None if it cannot go there."""
        return self._fit_at(p, len(self.passes))

    def find_insertion(self, p: Pass) -> Optional[Fit]:
        """Return the best fit for p before an already-placed pass, or None if there is none.

        Fits that leave placed passes alone win, then the earliest start, then the
        longest duration.
        """
        fits = [self._fit_at(p, position) for position in range(len(self.passes))]
        return min(
            (fit for fit in fits if fit is not None),
            key=lambda fit: (fit.disturbs, fit.start, -fit.dur_s),
            default=None,
        )

    def place(self, p: Pass, fit: Fit) -> None:
        """Place p using a fit found for the channel's current state."""
        for index, new_start, new_dur_s in fit.adjustments:
            if new_start is not None:
                self.passes[index].out_start = new_start
            if new_dur_s is not None:
                self.passes[index].out_dur_s = new_dur_s

        placed = copy.copy(p)
        placed.state = "sched"
        placed.out_start = fit.start
        placed.out_dur_s = fit.dur_s
        self.passes.insert(fit.position, placed)

    def _shortest_allowed(self, p: Pass) -> int:
        """Return the shortest duration p may be trimmed to.

        A pass requested shorter than the minimum duration keeps its full length.
        """
        full_dur_s = floor_to_10s_seconds(p.dur_s)
        return max(full_dur_s - self._max_trim, min(full_dur_s, self._min_duration))

    def _fit_at(self, p: Pass, position: int) -> Optional[Fit]:
        """Return the fit for p at one position, or None if the limits rule it out."""
        if floor_to_10s_seconds(p.dur_s) <= 0:
            return None
        leading = self._open_leading_gap(p, position)
        if leading is None:
            return None
        start, trims = leading
        trailing = self._open_trailing_gap(p, start, position)
        if trailing is None:
            return None
        dur_s, delays = trailing
        return Fit(position, start, dur_s, trims + delays)

    def _earliest_start(self, p: Pass, position: int) -> Optional[datetime]:
        """Return p's earliest start after the pass before position, or None past the delay cap."""
        earliest = p.start
        if self._busy_until is not None:
            earliest = max(earliest, self._busy_until + self._gap)
        if position > 0:
            prev = self.passes[position - 1]
            earliest = max(earliest, prev.out_start + timedelta(seconds=prev.out_dur_s) + self._gap)
        return ceil_start_within_delay(p.start, earliest, self._max_start_delay)

    def _open_leading_gap(self, p: Pass, position: int) -> Optional[Tuple[datetime, List[Adjustment]]]:
        """Return (start for p, adjustments), trimming the pass before it only if delay is not enough."""
        start = self._earliest_start(p, position)
        if start is not None:
            return start, []
        if position == 0:
            return None

        start = latest_start_within_delay(p.start, self._max_start_delay)
        prev = self.passes[position - 1]
        if start is None or prev.out_start >= start:
            return None  # prev does not come before p, so trimming it would not help
        room = int((start - self._gap - prev.out_start).total_seconds())
        new_dur_s = floor_to_10s_seconds(room)
        if new_dur_s < self._shortest_allowed(prev):
            return None
        return start, [(position - 1, None, new_dur_s)]

    def _open_trailing_gap(self, p: Pass, start: datetime, position: int) -> Optional[Tuple[int, List[Adjustment]]]:
        """Return (duration for p, adjustments) that clear the pass at position.

        The following pass is delayed as far as its remaining delay budget allows and
        p is trimmed for the rest. If that breaks a limit, p keeps its duration and the
        following passes absorb the whole shortfall.
        """
        dur_s = floor_to_10s_seconds(p.dur_s)
        if position == len(self.passes):
            return dur_s, []
        following = self.passes[position]
        clear_start = ceil_to_next_10s(start + timedelta(seconds=dur_s) + self._gap)
        shortfall = start_delay_seconds(following.out_start, clear_start)
        if shortfall <= 0:
            return dur_s, []

        budget = max(0, self._max_start_delay - start_delay_seconds(following.start, following.out_start))
        delay = min(shortfall, floor_to_10s_seconds(budget))
        trimmed_dur_s = floor_to_10s_seconds(dur_s - (shortfall - delay))
        if trimmed_dur_s >= self._shortest_allowed(p):
            delays = self._delay_from(position, following.out_start + timedelta(seconds=delay))
            if delays is not None:
                return trimmed_dur_s, delays

        delays = self._delay_from(position, clear_start)
        return None if delays is None else (dur_s, delays)

    def _delay_from(self, position: int, earliest: datetime) -> Optional[List[Adjustment]]:
        """Return the delays that let the pass at position start no sooner than earliest.

        Each delay cascades into the next pass until a gap absorbs it. Returns None if
        any pass would go over the start-delay cap.
        """
        adjustments = []  # type: List[Adjustment]
        for index in range(position, len(self.passes)):
            placed = self.passes[index]
            if placed.out_start >= earliest:
                break
            if start_delay_seconds(placed.start, earliest) > self._max_start_delay:
                return None
            adjustments.append((index, earliest, None))
            earliest = ceil_to_next_10s(earliest + timedelta(seconds=placed.out_dur_s) + self._gap)
        return adjustments


def running_until(passes: List[Pass], now: datetime) -> Optional[datetime]:
    """Return when the last of the passes under way at now ends, or None if there are none."""
    ends = [p.start + timedelta(seconds=p.dur_s) for p in passes if p.start < now]
    return max((end for end in ends if end > now), default=None)


def schedule_n_channels(
    passes: List[Pass],
    n_channels: int,
    gap_seconds: int = 190,
    max_trim_seconds: int = 180,
    max_start_delay: int = 180,
    channel_exclude_sats: Optional[List[set]] = None,
    min_duration_seconds: int = 180,
    station_passes: Optional[List[List[Pass]]] = None,
) -> Tuple[List[List[Pass]], List[Pass]]:
    """Place passes on channels in priority order; return (placed passes per channel, unscheduled).

    Each pass is appended to the channel where it can start earliest, or inserted between
    placed passes if no channel can append it. ChannelSchedule enforces the limits.

    Args:
        channel_exclude_sats: Lowercase satellite names that each channel must not get.
        station_passes: The passes each channel's own station has now, before
            deduplication. A channel stays empty until the ones already running end.
    """
    now = datetime.now()
    channels = [
        ChannelSchedule(
            gap_seconds,
            max_trim_seconds,
            max_start_delay,
            min_duration_seconds,
            running_until(station_passes[i], now) if station_passes else None,
        )
        for i in range(n_channels)
    ]
    unscheduled = []  # type: List[Pass]

    for p in sorted(passes, key=lambda p: (p.pri, p.start)):
        if p.start < now:
            unscheduled.append(p)
            continue

        eligible = [
            i for i in range(n_channels)
            if not (channel_exclude_sats and p.sat.lower() in channel_exclude_sats[i])
        ]
        # Append wherever possible: earliest start, then longest duration, then lowest channel.
        fits = [(i, channels[i].find_append(p)) for i in eligible]
        best = min(
            ((i, fit) for i, fit in fits if fit is not None),
            key=lambda c: (c[1].start, -c[1].dur_s, c[0]),
            default=None,
        )
        if best is None:
            # No channel can append p; insert it, disturbing placed passes only if necessary.
            fits = [(i, channels[i].find_insertion(p)) for i in eligible]
            best = min(
                ((i, fit) for i, fit in fits if fit is not None),
                key=lambda c: (c[1].disturbs, c[1].start, -c[1].dur_s, c[0]),
                default=None,
            )
        if best is None:
            unscheduled.append(p)
            continue
        i, fit = best
        channels[i].place(p, fit)

    return [channel.passes for channel in channels], unscheduled


def _open_for_write(path: str):
    """Open path for writing, refusing to follow a pre-existing symlink.

    Several paths this tool writes have predictable names (/tmp/*.sched,
    /tmp/cosched_not_scheduled, default cosched_out_N), so on shared stations
    a pre-created symlink must not be able to redirect a write elsewhere.
    """
    if os.path.islink(path):
        raise RuntimeError("refusing to write through symlink: {}".format(path))
    return open(path, "w", encoding="utf-8")


def write_schedule(path: str, passes: List[Pass]) -> None:
    """Write passes to a schedule file, with their adjusted times if they have been placed."""
    lines = [HEADER, ""]  # type: List[str]
    for i, p in enumerate(passes, start=1):
        dt = p.out_start or p.start
        dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
        lines.append(format_output_line(i, p.state, p.pri, p.sat, p.telem, dt, dur_s))
    with _open_for_write(path) as f:
        f.write("\n".join(lines).rstrip() + "\n")


class StationSettings:
    """The timeouts, SSH options and fetch behaviour every station in a run shares."""

    def __init__(
        self,
        timeout_secs=120,                # type: int
        remote_batch_secs_per_pass=10,   # type: int
        ssh_connect_timeout=30,          # type: int
        ssh_keepalive_interval=30,       # type: int
        ssh_keepalive_count_max=3,       # type: int
        run_resched=True,                # type: bool
    ):
        self.timeout_secs = timeout_secs  # per subprocess call
        self.remote_batch_secs_per_pass = remote_batch_secs_per_pass  # added per pass in a remote batch
        self.ssh_connect_timeout = ssh_connect_timeout
        self.ssh_keepalive_interval = ssh_keepalive_interval
        self.ssh_keepalive_count_max = ssh_keepalive_count_max
        self.run_resched = run_resched  # run resched before listsched when fetching


_interrupted = threading.Event()  # tells the threads of in_parallel() to give up


def in_parallel(function: Callable[[Any], Any], items: List[Any]) -> List[Future]:
    """Call function on every item at the same time; return the finished futures in item order.

    Ctrl-C reaches only the main thread, so it is passed on to the processes that the
    other threads are waiting for.
    """
    with ThreadPoolExecutor(max_workers=len(items) or 1) as pool:
        futures = [pool.submit(function, item) for item in items]
        try:
            wait(futures)
        except BaseException:
            _interrupted.set()
            raise
    return futures


def run_captured(argv, timeout):
    # type: (List[str], int) -> subprocess.CompletedProcess
    """Run argv and return the finished process with its output as text.

    Raises subprocess.TimeoutExpired after timeout seconds, once argv and every process
    it started are killed. subprocess.run() would kill only argv itself, and on Python 3.6
    it then waits, with no limit, for the rest to finish. Bytes that are not UTF-8 are
    kept as \\xNN instead of raising.
    """
    deadline = time.monotonic() + timeout
    with subprocess.Popen(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="backslashreplace",
        start_new_session=True,  # puts argv in a process group of its own
    ) as proc:
        try:
            while True:
                try:
                    out, err = proc.communicate(timeout=max(0, min(0.5, deadline - time.monotonic())))
                    break
                except subprocess.TimeoutExpired:  # a later call still returns all the output
                    if _interrupted.is_set() or time.monotonic() >= deadline:
                        raise subprocess.TimeoutExpired(argv, timeout)
        except BaseException:  # Ctrl-C no longer reaches the group by itself
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
    return subprocess.CompletedProcess(argv, proc.returncode, out, err)


def _run_process(argv: List[str], timeout: int, what: str, where: str = ""):
    """Run argv and return the finished process, whatever its exit status.

    Raises RuntimeError, naming the step as what, if it cannot start or times out.
    """
    try:
        return run_captured(argv, timeout=timeout)
    except FileNotFoundError:
        raise RuntimeError("{} not found on PATH".format(argv[0]))
    except subprocess.TimeoutExpired:
        raise RuntimeError("{} timed out after {}s{}".format(what, timeout, where))
    except Exception as e:
        raise RuntimeError("Error running {}: {}".format(what, e))


def _read_output(argv: List[str], timeout: int, what: str) -> str:
    """Run a command that only reads from a station and return its stdout."""
    proc = _run_process(argv, timeout, what)
    if proc.returncode != 0:
        raise RuntimeError("{} failed (exit {}): {}".format(what, proc.returncode, proc.stderr.strip()))
    return proc.stdout


def _print_any(text: str) -> None:
    """Print text, escaping what stdout cannot encode, so that output never stops a load."""
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    print(text.encode(encoding, "backslashreplace").decode(encoding))


def _finish_step(proc, what: str, note: str = "") -> None:
    """Pass on the stdout of a command that changed a station; raise RuntimeError if it failed.

    note is added to the end of the error.
    """
    if proc.stdout:
        _print_any(proc.stdout.strip())
    if proc.returncode != 0:
        err = proc.stderr.strip() if proc.stderr else ""
        raise RuntimeError(
            "{} exited with status {}{}{}".format(what, proc.returncode, ": {}".format(err) if err else "", note)
        )


def _is_executable(path: str) -> bool:
    return os.path.isfile(path) and os.access(path, os.X_OK)


def telemetry_to_chain(telem: str, chain_map: Dict[str, int], warnings: List[str]) -> int:
    """Map telemetry to a TeraScan chain number using a station's chain_map.

    Unknown telemetry falls back to DEFAULT_CHAIN and adds a warning.
    """
    key = (telem or "").strip().lower()
    if key not in chain_map:
        warnings.append("no chain mapping for telemetry {!r}; using chain {}".format(telem, DEFAULT_CHAIN))
        return DEFAULT_CHAIN
    return chain_map[key]


def mansched_commands(passes: List[Pass], chain_map: Dict[str, int], warnings: List[str]) -> List[List[str]]:
    """Return the mansched calls that load passes, in start-time order.

    chain_map is the telemetry -> chain mapping of the station being loaded. Telemetry it
    lacks adds a warning. Zero-length passes are left out.
    """
    commands = []  # type: List[List[str]]
    for p in sorted(passes, key=lambda x: x.out_start or x.start):
        start = p.out_start or p.start
        dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
        if dur_s <= 0:
            continue
        commands.append([
            MANSCHED,
            "telemetry={}".format(p.telem),
            "satellite={}".format(p.sat),
            "chain={}".format(telemetry_to_chain(p.telem, chain_map, warnings)),
            "start_date={}".format(start.strftime("%Y/%m/%d")),
            "start_time={}".format(start.strftime("%H:%M:%S")),
            "duration={}".format(seconds_to_mmss(dur_s)),
            "priority={}".format(p.pri),
            "orbit_number=0",
        ])
    return commands


def shell_line(argv: List[str]) -> str:
    """Return argv as one shell-quoted line."""
    return " ".join(shlex.quote(token) for token in argv)


class Load:
    """The replacement of one station's pass schedule, ready to run.

    commands are the mansched calls run() makes, in order, once the station is cleared.
    problem says why the station cannot be loaded, or is None. A load with a problem
    still lists its commands, using the built-in chain numbers, but refuses to run.
    warnings are for the operator and do not stop the load.
    """

    def __init__(self, commands, clear_and_load, problem=None, warnings=()):
        # type: (List[List[str]], Callable[[List[List[str]]], None], Optional[str], Sequence[str]) -> None
        self.commands = commands
        self.problem = problem
        self.warnings = warnings
        self._clear_and_load = clear_and_load

    def run(self) -> None:
        """Clear the station, then load every pass. Raises RuntimeError at the first failure.

        A load with no commands leaves the station untouched instead of emptying it.
        """
        if self.problem is not None:
            raise RuntimeError(self.problem)
        if self.commands:
            self._clear_and_load(self.commands)


class Station:
    """A TeraScan host whose pass schedule can be fetched and replaced.

    fetch() and prepare() change no schedule; only running the Load that prepare()
    returns does. They print nothing, so several stations can be contacted at once.
    """

    def __init__(self, name: str, settings: StationSettings):
        self.name = name
        self._settings = settings

    def fetch(self) -> str:
        """Return the station's current schedule as listsched prints it, or raise RuntimeError."""
        raise NotImplementedError

    def prepare(self, passes: List[Pass]) -> Load:
        """Check the station and return the load that would replace its schedule with passes."""
        problem = None  # type: Optional[str]
        warnings = []  # type: List[str]
        try:
            chain_map = chain_map_from_config(self._check(), self.name, warnings)
        except RuntimeError as exc:
            problem = str(exc)
            chain_map = _FALLBACK_CHAIN_MAP
        return Load(mansched_commands(passes, chain_map, warnings), self._clear_and_load, problem, warnings)

    def _check(self) -> str:
        """Confirm the station can be loaded and return the text of its system.config, if any.

        Changes nothing. Raises RuntimeError if the station cannot be reached or lacks
        clearsched or mansched.
        """
        raise NotImplementedError

    def _clear_and_load(self, commands: List[List[str]]) -> None:
        """Clear the station's schedule and run commands, or raise RuntimeError."""
        raise NotImplementedError


class LocalStation(Station):
    """The station this script runs on.

    clearsched and mansched run directly, one process per call, without the TeraScan
    profile; a RemoteStation sources the profile first.
    """

    def __init__(self, settings: StationSettings):
        super().__init__("local station", settings)

    def fetch(self) -> str:
        cmd = "source {} && ".format(PROFILE)
        if self._settings.run_resched:
            if not _is_executable(RESCHED):
                raise RuntimeError("resched not found or not executable at {}".format(RESCHED))
            cmd += "{} && ".format(shlex.quote(RESCHED))
        cmd += shlex.quote(LISTSCHED)
        return _read_output(["bash", "-c", cmd], self._settings.timeout_secs, "listsched")

    def _check(self) -> str:
        for path in (CLEARSCHED, MANSCHED):
            if not _is_executable(path):
                raise RuntimeError("Command not found or not executable: {}".format(path))
        try:
            with open(SYSTEM_CONFIG, "r", encoding="utf-8", errors="ignore") as f:
                return f.read()
        except OSError:
            return ""  # as for a remote station: warn and use the built-in chain numbers

    def _clear_and_load(self, commands: List[List[str]]) -> None:
        timeout = self._settings.timeout_secs
        print("Running: {}".format(CLEARSCHED))
        _finish_step(_run_process([CLEARSCHED], timeout, "Command", ": {}".format(CLEARSCHED)), "Command")
        print("Cleared terascan schedule")
        for command in commands:
            _print_any("Running: " + " ".join(command))
            _finish_step(_run_process(command, timeout, "mansched"), "mansched")


class RemoteStation(Station):
    """A station reached over SSH, in batch mode so that nothing can prompt.

    Each remote command goes to ssh as a single string. Separate argv elements would be
    joined with spaces, breaking the remote shell's parsing of the operators in them.
    """

    def __init__(self, host: str, settings: StationSettings):
        super().__init__(host, settings)
        self._host = host

    def fetch(self) -> str:
        script = "source {} && ".format(PROFILE)
        if self._settings.run_resched:
            script += (
                "if [ ! -x {resched} ]; then "
                "echo 'resched not found or not executable at {resched}' >&2; "
                "exit 127; "
                "fi && {resched} && "
            ).format(resched=shlex.quote(RESCHED))
        script += shlex.quote(LISTSCHED)
        return self._read("bash -lc " + shlex.quote(script))

    def _check(self) -> str:
        script = (
            "for cmd in {clearsched} {mansched}; do "
            "if [ ! -f $cmd ] || [ ! -x $cmd ]; then "
            "echo \"Command not found or not executable: $cmd\" >&2; exit 127; "
            "fi; done; "
            "if [ -r {config} ]; then cat {config}; fi"
        ).format(
            clearsched=shlex.quote(CLEARSCHED), mansched=shlex.quote(MANSCHED), config=shlex.quote(SYSTEM_CONFIG)
        )
        return self._read("bash -c " + shlex.quote(script))

    def _clear_and_load(self, commands: List[List[str]]) -> None:
        # One session does it all, so no second connection can fail once the station is empty.
        # Stop before clearing if the profile cannot be sourced, then enable errexit so
        # the script stops at the first failure. set -e comes after the source so it does
        # not apply to commands inside the TeraScan profile.
        script = (
            "source {profile} || {{ echo 'failed to source {profile}' >&2; exit 1; }}\n"
            "set -e\n"
            "{clearsched} || {{ status=$?; echo 'clearsched failed' >&2; exit $status; }}\n"
        ).format(profile=PROFILE, clearsched=shlex.quote(CLEARSCHED))
        script += "\n".join(shell_line(command) for command in commands)
        # --timeout-secs each for clearsched and the mansched batch, plus an allowance per
        # pass. A fixed timeout could expire on a long schedule after the station is cleared.
        timeout = 2 * self._settings.timeout_secs + len(commands) * self._settings.remote_batch_secs_per_pass
        print(
            "Running remote clearsched and mansched batch for {} pass(es) on {} (timeout {}s)".format(
                len(commands), self._host, timeout
            )
        )
        unknown = "; the state of its schedule is unknown: it may be unchanged, cleared or partly loaded"
        proc = _run_process(
            self._ssh("bash -lc " + shlex.quote(script)),
            timeout,
            "remote load",
            " on {}{}".format(self._host, unknown),
        )
        _finish_step(proc, "remote load", unknown if proc.returncode == SSH_FAILED else "")

    def _read(self, remote_cmd: str) -> str:
        return _read_output(self._ssh(remote_cmd), self._settings.timeout_secs, "ssh to {}".format(self._host))

    def _ssh(self, remote_cmd: str) -> List[str]:
        """Return the ssh argv used for every remote call (batch mode, timeouts, keepalives)."""
        return [
            "ssh",
            "-n",
            "-o",
            "LogLevel=ERROR",  # -q would also hide why a connection failed
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout={}".format(self._settings.ssh_connect_timeout),
            "-o",
            "ServerAliveInterval={}".format(self._settings.ssh_keepalive_interval),
            "-o",
            "ServerAliveCountMax={}".format(self._settings.ssh_keepalive_count_max),
            self._host,
            remote_cmd,
        ]


def make_station(host: Optional[str], settings: StationSettings) -> Station:
    """Return the station at an SSH host, or the local station when host is None."""
    return LocalStation(settings) if host is None else RemoteStation(host, settings)


def default_output_paths(input1: str, n: int) -> List[str]:
    """Return n default output paths (cosched_out_1 .. cosched_out_N) next to input1."""
    base_dir = os.path.dirname(os.path.abspath(input1))
    return [os.path.join(base_dir, f"cosched_out_{i + 1}") for i in range(n)]


def file_label(kind: str, host: str, used_labels: Set[str]) -> str:
    """Return a file name stem for a host's schedule and add it to used_labels.

    Characters outside [A-Za-z0-9_.-] become '_', so a host cannot name a path outside
    SCHED_DIR. A number is added if another host already has the same label.
    """
    base_label = "{}_{}".format(kind, re.sub(r"[^A-Za-z0-9_.-]", "_", host))
    candidate = base_label
    suffix = 2
    while candidate in used_labels:
        candidate = "{}_{}".format(base_label, suffix)
        suffix += 1
    used_labels.add(candidate)
    return candidate


def write_raw_schedule(label: str, content: str) -> str:
    """Write raw listsched output to SCHED_DIR/<label>.sched and return the path.

    label must come from file_label(), which makes it safe to use in a path.
    """
    path = os.path.join(SCHED_DIR, "{}.sched".format(label))
    with _open_for_write(path) as f:
        f.write(content)
    return path


def main(make_station=make_station):
    # type: (Callable[[Optional[str], StationSettings], Station]) -> None
    """Run the command line. Tests pass their own make_station to stand in for real stations."""
    defaults = StationSettings()
    ap = argparse.ArgumentParser(
        description=(
            "Co-schedule satellite pass lists into one or more gap-constrained schedules. "
            "In file mode, channel 1 is pushed locally and additional channels map to "
            "--remote-host entries in order. In fetch mode, each successfully fetched "
            "channel is pushed back to the source it was fetched from. Use --fetch to "
            "retrieve schedules automatically via listsched before scheduling."
        )
    )
    ap.add_argument(
        "inputs",
        nargs="*",
        help="One or more schedule files to merge and co-schedule. Required unless --fetch is used.",
    )
    ap.add_argument(
        "--fetch",
        action="store_true",
        default=False,
        help=(
            "Fetch schedules by running resched + listsched locally and on each --remote-host, "
            "write them to {0}/local_<hostname>.sched and {0}/remote_<host>.sched, "
            "then use those files as inputs.".format(SCHED_DIR)
        ),
    )
    ap.add_argument(
        "--no-resched",
        action="store_true",
        default=False,
        help="In fetch mode, do not run /opt/terascan/bin/resched before listsched.",
    )
    ap.add_argument(
        "--out",
        dest="outputs",
        action="append",
        default=[],
        metavar="PATH",
        help=(
            "Output path for each channel (repeat for each channel; defaults to cosched_out_N next to the "
            "first input). In fetch mode the first --out is the local schedule and each further --out "
            "matches a --remote-host in order, even if some fetches fail."
        ),
    )
    ap.add_argument("--gap", type=int, default=190, help="Minimum gap in seconds between passes on a channel (default: 190)")
    ap.add_argument("--max-trim", type=int, default=180, help="Maximum total duration reduction allowed per pass in seconds (default: 180)")
    ap.add_argument("--min-duration", type=int, default=180, help="Never trim a pass below this many seconds; passes requested shorter keep their full length (default: 180)")
    ap.add_argument("--max-start-delay", type=int, default=180, help="Maximum start delay allowed for a pass in seconds (default: 180; minimum 10 because starts are ceiled to 10-second boundaries)")
    ap.add_argument(
        "--timeout-secs",
        type=int,
        default=defaults.timeout_secs,
        help=(
            "Subprocess timeout in seconds for clearsched/mansched/listsched/ssh calls (default: 120). "
            "Loading a remote station takes one ssh call, which gets twice this plus "
            "--remote-batch-secs-per-pass for each pass."
        ),
    )
    ap.add_argument("--ssh-connect-timeout", type=int, default=defaults.ssh_connect_timeout, help="SSH connection timeout in seconds (default: 30)")
    ap.add_argument("--ssh-keepalive-interval", type=int, default=defaults.ssh_keepalive_interval, help="SSH ServerAliveInterval in seconds (default: 30)")
    ap.add_argument("--ssh-keepalive-count-max", type=int, default=defaults.ssh_keepalive_count_max, help="SSH ServerAliveCountMax (default: 3)")
    ap.add_argument(
        "--remote-batch-secs-per-pass",
        type=int,
        default=defaults.remote_batch_secs_per_pass,
        help=(
            "Extra timeout in seconds per pass when loading a remote station, added to twice --timeout-secs "
            "(default: {})".format(defaults.remote_batch_secs_per_pass)
        ),
    )
    ap.add_argument(
        "--remote-host",
        dest="remote_hosts",
        action="append",
        default=[],
        metavar="HOST",
        help=(
            "Remote station as an SSH target, e.g. user@host (repeat for each station). File mode: push "
            "target for channel 2, 3, ... in order. Fetch mode: also a schedule source."
        ),
    )
    ap.add_argument(
        "--exclude-sat",
        dest="exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from ALL channels (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--local-exclude-sat",
        dest="local_exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from the local channel only (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--remote-exclude-sat",
        dest="remote_exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from all remote channels (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--sat-priority",
        dest="sat_priorities",
        action="append",
        default=[],
        metavar="SAT=PRIORITY",
        help=(
            "Override the priority for a specific satellite (e.g. metop-3=2). "
            "Repeat for multiple satellites. Case-insensitive. "
            "Applied to all channels after scheduling: it sets the priority written to the output "
            "files and passed to mansched, but does not change which passes are scheduled."
        ),
    )
    ap.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help=(
            "Write the channel output files and print the clearsched/mansched plan, "
            "but do not run clearsched or mansched on any station."
        ),
    )
    args = ap.parse_args()

    if args.fetch and args.inputs:
        ap.error("positional inputs are not accepted with --fetch (schedules are fetched automatically)")

    sat_priority_map = {}  # type: Dict[str, int]
    for entry in args.sat_priorities:
        if "=" not in entry:
            ap.error("--sat-priority must be in SAT=PRIORITY format, got: {}".format(entry))
        sat_raw, _, pri_str = entry.partition("=")
        try:
            sat_priority_map[sat_raw.strip().lower()] = int(pri_str.strip())
        except ValueError:
            ap.error("--sat-priority priority must be an integer, got: {!r}".format(pri_str.strip()))

    for host in args.remote_hosts:
        if args.remote_hosts.count(host) > 1:
            ap.error("--remote-host {} is given more than once; its second load would clear its first".format(host))

    if args.gap < 0:
        ap.error("--gap must be >= 0")
    if args.max_trim < 0:
        ap.error("--max-trim must be >= 0")
    if args.min_duration < 0:
        ap.error("--min-duration must be >= 0")
    if args.max_start_delay < 10:
        ap.error(
            "--max-start-delay must be >= 10: start times are ceiled to 10-second boundaries, "
            "so an unaligned pass always needs up to 9 s of alignment delay"
        )
    if args.timeout_secs <= 0:
        ap.error("--timeout-secs must be > 0")
    if args.ssh_connect_timeout <= 0:
        ap.error("--ssh-connect-timeout must be > 0")
    if args.ssh_keepalive_interval <= 0:
        ap.error("--ssh-keepalive-interval must be > 0")
    if args.ssh_keepalive_count_max <= 0:
        ap.error("--ssh-keepalive-count-max must be > 0")
    if args.remote_batch_secs_per_pass < 0:
        ap.error("--remote-batch-secs-per-pass must be >= 0")

    settings = StationSettings(
        timeout_secs=args.timeout_secs,
        remote_batch_secs_per_pass=args.remote_batch_secs_per_pass,
        ssh_connect_timeout=args.ssh_connect_timeout,
        ssh_keepalive_interval=args.ssh_keepalive_interval,
        ssh_keepalive_count_max=args.ssh_keepalive_count_max,
        run_resched=not args.no_resched,
    )

    # Station schedules and fetched files can contain operational data; keep
    # new files private to the running user even in world-writable /tmp.
    os.umask(0o077)

    # The local station, then one per --remote-host in order.
    hosts = [None] + args.remote_hosts  # type: List[Optional[str]]
    if args.fetch:
        input_paths = []             # type: List[str]
        channel_stations = []        # type: List[Optional[Station]]
        channel_slots = []           # type: List[int]  # 0 = local, k = --remote-host #k
        n_slots = len(hosts)
        used_labels = set()          # type: Set[str]
        failures = 0

        stations = [make_station(host, settings) for host in hosts]
        fetches = in_parallel(lambda station: station.fetch(), stations)
        for slot, (host, station, fetch) in enumerate(zip(hosts, stations, fetches)):
            kind = "local" if host is None else "remote"
            label = file_label(kind, host or socket.gethostname(), used_labels)
            try:
                content = fetch.result()
                if not schedule_content_has_passes(content):
                    raise RuntimeError("{} schedule fetch returned no pass entries".format(kind))
                path = write_raw_schedule(label, content)
            except Exception as e:
                source = "local schedule" if host is None else "schedule from {}".format(host)
                print("ERROR fetching {}: {}".format(source, e), file=sys.stderr)
                failures += 1
                continue
            print("Fetched {} schedule{} to {}".format(kind, " from {}".format(host) if host else "", path))
            input_paths.append(path)
            channel_stations.append(station)
            channel_slots.append(slot)

        if not input_paths:
            print("ERROR: no schedules could be fetched; aborting.", file=sys.stderr)
            sys.exit(1)
        if failures:
            print(f"WARNING: {failures} fetch(es) failed; continuing with {len(input_paths)} schedule(s).")

    else:
        if not args.inputs:
            ap.error("at least one input file is required (or use --fetch to retrieve schedules automatically)")
        input_paths = args.inputs
        # Channels beyond the last host have no station and are only written to their output file.
        channel_stations = [
            make_station(hosts[i], settings) if i < len(hosts) else None for i in range(len(input_paths))
        ]
        channel_slots = list(range(len(input_paths)))
        n_slots = len(input_paths)

    n_channels = len(input_paths)

    if len(args.outputs) > n_slots:
        print(
            "WARNING: {} of the {} --out values have no matching channel and will be ignored".format(
                len(args.outputs) - n_slots, len(args.outputs)
            ),
            file=sys.stderr,
        )

    station_passes = []  # type: List[List[Pass]]
    for path in input_paths:
        try:
            station_passes.append(parse_schedule(path))
        except OSError as exc:
            print("ERROR: cannot read input file {}: {}".format(path, exc), file=sys.stderr)
            sys.exit(1)
    uniq = dedupe_passes([p for passes in station_passes for p in passes])

    global_excl = {s.lower() for s in args.exclude_sats}
    local_excl = {s.lower() for s in args.local_exclude_sats}
    remote_excl = {s.lower() for s in args.remote_exclude_sats}

    channel_exclude_sats = [global_excl | (local_excl if slot == 0 else remote_excl) for slot in channel_slots]

    for i, excl in enumerate(channel_exclude_sats, start=1):
        if excl:
            print(f"Channel {i}: excluding satellites: {', '.join(sorted(excl))}")

    if sat_priority_map:
        for sat, pri in sorted(sat_priority_map.items()):
            print("Satellite priority override: {} -> {}".format(sat, pri))

    channels, unscheduled = schedule_n_channels(
        uniq,
        n_channels=n_channels,
        gap_seconds=args.gap,
        max_trim_seconds=args.max_trim,
        max_start_delay=args.max_start_delay,
        channel_exclude_sats=channel_exclude_sats,
        min_duration_seconds=args.min_duration,
        station_passes=station_passes,
    )

    if sat_priority_map:
        for ch in channels:
            for p in ch:
                override = sat_priority_map.get(p.sat.lower())
                if override is not None:
                    p.pri = override

    # Paths follow each channel's source slot, so a failed fetch never shifts another
    # source's output onto the wrong path.
    default_paths = default_output_paths(input_paths[0], n_slots)
    out_paths = [args.outputs[s] if s < len(args.outputs) else default_paths[s] for s in channel_slots]

    for i, (ch, path) in enumerate(zip(channels, out_paths), start=1):
        try:
            write_schedule(path, ch)
        except (OSError, RuntimeError) as exc:
            print("ERROR: writing channel {} output {}: {}".format(i, path, exc), file=sys.stderr)
            sys.exit(1)
        print(f"Wrote {len(ch)} passes to channel {i}: {path}")

    not_sched_path = "/tmp/cosched_not_scheduled"
    try:
        write_schedule(not_sched_path, unscheduled)
    except (OSError, RuntimeError) as exc:
        print("ERROR: writing unscheduled passes to {}: {}".format(not_sched_path, exc), file=sys.stderr)
        sys.exit(1)
    print(f"Wrote {len(unscheduled)} unscheduled passes to {not_sched_path}")

    # Prepare every load, which checks its station, before running any. A station that
    # cannot be loaded aborts the run before anything is cleared. Stations with no passes
    # to load are not contacted.
    to_load = [i for i, station in enumerate(channel_stations) if station is not None and channels[i]]
    checks = in_parallel(lambda i: channel_stations[i].prepare(channels[i]), to_load)
    loads = {}  # type: Dict[int, Load]
    for i, check in zip(to_load, checks):
        station = channel_stations[i]
        load = loads[i] = check.result()
        for warning in load.warnings:
            print("WARNING: {}".format(warning), file=sys.stderr)
        if load.problem is not None and args.dry_run:
            print(
                "WARNING: dry run: {} cannot be loaded ({}); "
                "showing its plan with built-in chain defaults".format(station.name, load.problem),
                file=sys.stderr,
            )
        elif load.problem is not None:
            print(
                "ERROR checking {}: {}; no schedules were changed.".format(station.name, load.problem),
                file=sys.stderr,
            )
            sys.exit(1)

    for i, (station, ch) in enumerate(zip(channel_stations, channels), start=1):
        load = loads.get(i - 1)
        if not ch:
            print("Channel {} has no passes; not pushing (station schedule left untouched).".format(i))
        elif load is None:
            print(f"No push target configured for channel {i}; skipping push.")
        elif args.dry_run:
            print("DRY RUN channel {}: would clear {} and load:".format(i, station.name))
            for command in load.commands:
                print("  " + shell_line(command))
        else:
            try:
                load.run()
            except RuntimeError as exc:
                print("ERROR pushing channel {}: {}".format(i, exc), file=sys.stderr)
                sys.exit(1)


if __name__ == "__main__":
    main()
